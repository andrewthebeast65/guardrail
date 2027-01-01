"use strict";
// Everything shown here can contain attacker-controlled text (error messages, request bodies, model
// output). The page is built from DOM nodes and text only; never assign HTML strings.

const POLL_MS = 2000;
const $ = (id) => document.getElementById(id);

const form = { approver: load("approver"), reason: "", error: "", busy: false };
let incidents = [];
let current = null;      // the incident on screen, as the API returned it
let shownId = null;      // the incident the sections below were built for
let generation = 0;      // drops responses that arrive after a newer request

function load(key) {
  try { return localStorage.getItem(key) || ""; } catch { return ""; }
}
function store(key, value) {
  try { localStorage.setItem(key, value); } catch { /* private mode: just not remembered */ }
}

function h(tag, props = {}, ...children) {
  const el = document.createElement(tag);
  for (const [k, v] of Object.entries(props)) {
    if (v === undefined || v === null || v === false) continue;
    if (k.startsWith("on")) el.addEventListener(k.slice(2), v);
    else el.setAttribute(k, v === true ? "" : v);
  }
  el.append(...children.flat().filter((c) => c !== null && c !== undefined && c !== false));
  return el;
}

const ACTIONS = { open_pr: "open a draft pull request", rollback: "roll back the release" };
const words = (s) => String(s).replaceAll("_", " ");
const clock = (ts) => new Date(ts * 1000).toLocaleTimeString([], { hour12: false });
const when = (ts) => new Date(ts * 1000).toLocaleString();

function left(expiresAt) {
  const min = Math.round((expiresAt - Date.now() / 1000) / 60);
  if (min >= 120) return `${Math.round(min / 60)} h left`;
  return min >= 1 ? `${min} min left` : "less than a minute left";
}

// Replace a region only when its data changed, so polling does not reset focus, selection, open
// <details> or a button that is being pressed.
const drawn = new WeakMap();
function draw(el, data, build) {
  const key = JSON.stringify(data);
  if (drawn.get(el) === key) return;
  drawn.set(el, key);
  el.replaceChildren(...[build()].flat().filter(Boolean));
}

async function api(path, options) {
  const res = await fetch(path, options);
  const body = await res.json().catch(() => null);
  if (!res.ok) {
    const detail = body && body.detail;
    const err = new Error(typeof detail === "string" ? detail : `the control plane answered HTTP ${res.status}`);
    err.status = res.status;
    throw err;
  }
  return body;
}

// ---- incident list ----

function drawList() {
  const selected = route();
  // Whatever waits for a person comes first, then newest first.
  const rows = [...incidents].sort((a, b) =>
    (b.pending_approval ? 1 : 0) - (a.pending_approval ? 1 : 0) || b.opened_at - a.opened_at);
  const waiting = rows.filter((i) => i.pending_approval).length;
  $("waiting").textContent = waiting ? `${waiting} waiting for a decision` : "";
  document.title = waiting ? `(${waiting}) guardrail` : "guardrail";
  draw($("incidents"), [rows, selected], () => rows.length
    ? rows.map((i) => h("a", { class: "row", href: `#/incidents/${encodeURIComponent(i.id)}`,
        "aria-current": i.id === selected && "true" },
      h("span", { class: "line" }, h("span", { class: "kind" }, words(i.kind)), stateLabel(i.state)),
      h("span", { class: "line muted" }, h("span", {}, `${i.service}, ${i.severity}`), h("span", {}, clock(i.opened_at))),
      i.summary && h("span", { class: "summary" }, i.summary)))
    : h("p", { class: "muted" }, "No incidents."));
}

const stateLabel = (state) => h("span", { class: `state ${state}` }, words(state));

// ---- incident detail ----

function drawCanary(c) {
  const verdict = { running: `Watching ${c.to_version} before the rollback counts as a success.`,
    passed: `${c.to_version} passed`, failed: `${c.to_version} failed`,
    inconclusive: `No verdict on ${c.to_version}` }[c.status];
  const why = c.last?.reason;
  return [h("h2", {}, "Canary after rollback"),
    h("p", {}, c.status === "running" ? verdict : `${verdict}: ${c.reason}.`),
    c.status === "running" && why && h("p", {}, `Last check: ${why}.`),
    h("p", { class: "muted" }, `${c.checks} checks, ${c.clean_checks} clean, ${c.failed_checks} failed.`)];
}

const incidentLink = (id, text) => h("a", { href: `#/incidents/${encodeURIComponent(id)}` }, text);

function drawCorrelation(state, c, affected) {
  const out = [];
  if (c?.caused_by) {
    out.push(h("p", {}, state === "linked" ? "Caused by " : "Was linked to ",
      incidentLink(c.caused_by, `an incident in ${c.dependency}`), ". ",
      state === "linked" && "Nothing is changed here; this closes when its own traffic is clean again."));
  } else if (state === "correlating") {
    out.push(h("p", {}, `The evidence points to ${c.dependency}. Waiting for an incident there that explains it.`));
  }
  if (c?.requests?.length) {
    out.push(h("p", {}, `Calls followed into ${c.dependency}:`),
      h("ul", {}, c.requests.map((r) => h("li", {}, r.summary, " ", h("span", { class: "id muted" }, `trace ${r.trace_id}`)))));
  }
  if (affected.length) {
    out.push(h("p", {}, "Also failing because of this: ",
      affected.flatMap((a, i) => [i > 0 && ", ", incidentLink(a.incident_id, a.service)])));
  }
  return out.length ? [h("h2", {}, "Related incidents"), ...out] : [];
}

const SECTIONS = ["head", "correlation", "diagnosis", "decision", "canary", "change", "timeline"];

function drawDetail(inc) {
  const main = $("detail");
  if (shownId !== inc.id) {
    shownId = inc.id;
    Object.assign(form, { reason: "", error: "" });
    main.replaceChildren(...SECTIONS.map((name) => h("section", { class: name })));
    window.scrollTo(0, 0);
  }
  const at = Object.fromEntries(SECTIONS.map((name, i) => [name, main.children[i]]));
  const ctx = inc.context;
  const approval = inc.approvals.at(-1) || null;

  draw(at.head, [inc.kind, inc.service, inc.severity, inc.state], () => [
    h("h1", {}, `${words(inc.kind)} in ${inc.service}`),
    h("p", { class: "muted" }, stateLabel(inc.state), `, ${inc.severity}, opened ${when(inc.opened_at)}, `,
      h("span", { class: "id" }, inc.id))]);

  draw(at.correlation, [inc.state, ctx.correlation, ctx.affected], () =>
    drawCorrelation(inc.state, ctx.correlation, ctx.affected || []));

  draw(at.diagnosis, [ctx.diagnosis || null, inc.state], () => {
    const dx = ctx.diagnosis;
    if (!dx) return ["linked", "correlating"].includes(inc.state) || inc.state === "resolved" ? []
      : h("p", { class: "muted" }, "No diagnosis yet.");
    return [h("h2", {}, "Diagnosis"), h("p", {}, dx.summary), h("p", {}, dx.root_cause),
      h("p", { class: "muted" }, `Recommended: ${words(dx.recommended_action)}. `,
        `Confidence ${Math.round(dx.confidence * 100)}%.`)];
  });

  at.decision.classList.toggle("pending", approval?.status === "pending");
  const outcome = inc.timeline.findLast((t) => t.branch) || null;
  draw(at.decision, [approval, outcome, form.busy, form.error], () => drawDecision(approval, outcome));
  updateExpiry(approval);

  draw(at.canary, ctx.canary || null, () => ctx.canary ? drawCanary(ctx.canary) : []);

  // For a pending request, show exactly what was submitted for approval.
  const diff = approval?.details.diff || ctx.diff;
  draw(at.change, [diff, ctx.patch, ctx.repro_test, ctx.test_output], () => !diff ? [] : [
    h("h2", {}, "Proposed change"),
    ctx.patch && h("p", {}, ctx.patch.rationale),
    diffView(diff),
    fold(`Regression test (${ctx.repro_test_path})`, ctx.repro_test),
    fold("Test output", ctx.test_output)]);

  draw(at.timeline, inc.timeline, () => [h("h2", {}, "Timeline"),
    h("ol", { class: "timeline" }, inc.timeline.map(timelineRow))]);
}

function drawDecision(approval, outcome) {
  if (!approval) return [];
  const action = ACTIONS[approval.action] || words(approval.action);
  if (approval.status !== "pending") {
    const url = outcome?.url;
    return [h("h2", {}, `Request to ${action}: ${approval.status}`),
      h("p", {}, approval.summary),
      approval.decided_by && h("p", { class: "muted" },
        `By ${approval.decided_by}${approval.reason ? `: ${approval.reason}` : ""}`),
      outcome && h("p", {}, "Branch ", h("code", {}, outcome.branch),
        /^https:\/\//.test(url || "") && [" ", h("a", { href: url, rel: "noreferrer", target: "_blank" }, "Pull request")])];
  }
  const submit = (approved) => () => decide(approval, approved);
  return [
    h("h2", {}, `Approval needed: ${action}`),
    h("p", {}, approval.summary),
    h("p", { class: "muted", id: "expiry" }),
    h("div", { class: "form" },
      h("label", {}, "Your name", input("approver", { autocomplete: "name", maxlength: 100, required: true })),
      h("label", {}, "Reason (optional)", input("reason", { maxlength: 2000 })),
      h("div", { class: "buttons" },
        h("button", { type: "button", onclick: submit(true), disabled: form.busy }, "Approve"),
        h("button", { type: "button", class: "deny", onclick: submit(false), disabled: form.busy }, "Deny"))),
    h("p", { class: "error", role: "alert" }, form.error)];
}

function updateExpiry(approval) {
  const el = $("expiry");
  if (el && approval) el.textContent = `Expires ${when(approval.expires_at)} (${left(approval.expires_at)}). ` +
    "If nobody decides, nothing is changed and the incident is escalated.";
}

function input(name, props) {
  const el = h("input", { name, type: "text", ...props, oninput: () => { form[name] = el.value; } });
  el.value = form[name];
  return el;
}

function fold(title, text) {
  return text ? h("details", {}, h("summary", {}, title), h("pre", {}, text)) : null;
}

function diffView(diff) {
  const kind = (l) => l.startsWith("@@") || l.startsWith("+++") || l.startsWith("---") ? "hunk"
    : l.startsWith("+") ? "add" : l.startsWith("-") ? "del" : "";
  return h("pre", { class: "diff", tabindex: "0", "aria-label": "Diff" },
    diff.replace(/\n$/, "").split("\n").map((l) => h("span", { class: kind(l) }, l || " ")));
}

function timelineRow({ ts, what, ...data }) {
  const facts = Object.entries(data).filter(([, v]) => v !== null && v !== "")
    .map(([k, v]) => `${words(k)}: ${typeof v === "object" ? JSON.stringify(v) : v}`);
  return h("li", {}, h("time", { datetime: new Date(ts * 1000).toISOString() }, clock(ts)),
    h("div", {}, h("div", {}, words(what).replace(" -> ", " → ")),
      facts.length > 0 && h("div", { class: "data" }, facts.join(", "))));
}

// ---- decisions ----

async function decide(approval, approved) {
  if (form.busy) return;
  form.approver = form.approver.trim();
  if (!form.approver) {
    form.error = "Enter your name first. It is recorded with the decision.";
    drawDetail(current);
    document.querySelector("input[name=approver]").focus();
    return;
  }
  store("approver", form.approver);
  Object.assign(form, { busy: true, error: "" });
  drawDetail(current);
  let error = "";
  try {
    // The id belongs to the request that was on screen when the button was pressed.
    await api(`/approvals/${encodeURIComponent(approval.id)}/decision`, {
      method: "POST", headers: { "content-type": "application/json" },
      body: JSON.stringify({ approved, approver: form.approver, reason: form.reason }) });
  } catch (err) {
    error = `Not recorded: ${err.message}`;
    if (err.status === undefined) error = "No answer from the control plane. Check the state below before trying again.";
  }
  form.busy = false;
  if (route() === approval.incident_id) form.error = error;
  await refresh();
  if (current) drawDetail(current);
}

// ---- polling and routing ----

function route() {
  const m = location.hash.match(/^#\/incidents\/([^/]+)$/);
  try { return m ? decodeURIComponent(m[1]) : null; } catch { return null; }
}

function message(text) {
  current = shownId = null;
  $("detail").replaceChildren(h("p", { class: "muted" }, text));
}

async function refresh() {
  const mine = ++generation;
  const id = route();
  try {
    const [list, inc] = await Promise.all([
      api("/incidents"),
      id && api(`/incidents/${encodeURIComponent(id)}`).catch((err) => {
        if (err.status === 404) return null;
        throw err;
      })]);
    if (mine !== generation) return;
    incidents = list;
    $("connection").textContent = "";
    drawList();
    if (inc) drawDetail(current = inc);
    else message(id ? `There is no incident ${id}.` : list.length ? "Select an incident." : "Nothing has gone wrong yet.");
  } catch (err) {
    if (mine === generation) $("connection").textContent = `Not up to date: ${err.message}`;
  }
}

async function poll() {
  if (!document.hidden && !form.busy) await refresh();
  setTimeout(poll, POLL_MS);
}

window.addEventListener("hashchange", refresh);
document.addEventListener("visibilitychange", () => { if (!document.hidden && !form.busy) refresh(); });
poll();
