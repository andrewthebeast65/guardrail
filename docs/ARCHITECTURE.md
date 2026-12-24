# Architecture

An event-driven multi-agent system that watches a microservice, turns anomalies into
incidents, and drives each incident to one of three outcomes: a verified pull request,
an approved rollback, or an escalation to a human with full context. Agents never talk
to each other directly; they publish and consume events on a bus, and every event lands
in an append-only audit log.

```
 checkout service ──metrics/errors──▶ Monitor ──anomaly.detected──▶ Triage ──incident.opened──▶ Diagnosis
                                                                                                │
                      ┌──────────────────────── diagnosis.completed ───────────────────────────┤
                      ▼                                                                         ▼
                   Repro (sandbox: test must FAIL) ──repro.completed──▶ Fix ──[policy]──▶ Verify (sandbox:
                                                                        ▲   fix.proposed     test + suite PASS)
                                                                        └──── fix.rejected ◀──────┤
                                                                                                  ▼ fix.verified
        Gate ◀── diagnosis.completed (rollback) ─────────────────────────────────────────────── Gate
         │ [policy] approval.requested ──▶ human (control-plane API) ──▶ approval.decided
         ├──▶ PR agent: branch + commit + draft PR (never merges)            ──▶ pr.opened
         └──▶ Rollback agent: roll back, confirm recovery                     ──▶ incident.resolved
   Any stage can emit policy.violation and incident.escalated.
```

## Components

| Component | File | Role |
|---|---|---|
| Event bus | `remediator/bus.py` | `InMemoryBus` (tests, demo) and `RedisStreamsBus` (XADD / XREADGROUP / XACK consumer groups, at-least-once). Consumer names are stable across restarts (`REMEDIATOR_CONSUMER`, default the hostname), so a restarted process re-reads its own unacked messages; XAUTOCLAIM picks up messages a dead replica held past `claim_idle_ms`; a message delivered more than `max_deliveries` times is dead-lettered instead of crash-looping. Failed handlers go to `bus.dead_letter`. |
| Monitor | `agents/monitor.py`, `baseline.py`, `metrics.py` | Polls a `MetricsSource` and checks error rate and p95 latency two ways. Learned baselines (`BaselineDetector`): an EWMA mean and variance per signal (half-life in polls), firing when a value exceeds `mean + k * spread`, where the spread is floored (absolute, and relative to the mean) so a flat signal does not fire on jitter; with `season_s`/`buckets` each time-of-season bucket (e.g. hour of day, UTC) keeps its own baseline and falls back to the overall one until warm. Nothing is judged before `warmup` samples, and a baseline only learns from polls with enough traffic, a healthy target and no anomaly, so an incident never becomes the new normal. The static `Thresholds` stay as hard SLO ceilings: they apply during warm-up and catch a service that was bad from the start. Busy routes in `by_path` get baselines of their own (`ServiceBaselines`), so one endpoint that regresses fires even when the service-wide numbers hide it; a route needs `route_min_requests` per window, and `route_min_errors` before its error rate can fire, and at most `max_routes` are kept. Static ceilings are service-level only, so a route that was bad from its first poll is learned as normal unless it pushes the service over a ceiling. Each anomaly carries a `detection` record (signal, value, reasons `baseline`/`route_baseline`/`ceiling`/`unhealthy`, the baseline it was judged against, the regressed routes), which triage keeps on the incident and the latency diagnosis quotes. An unhealthy target fires too; errors right after a deploy are tagged `deploy_regression`. Cooldown per anomaly kind. Sources: `ServiceMetricsSource` (the service's `/internal/metrics` window) or `PrometheusMetricsSource` (PromQL over the Prometheus HTTP API: `sum by (path) (increase(http_requests_total[w]))`, the same for 5xx, `histogram_quantile` over `http_request_duration_seconds_bucket` overall and `by (path, le)`, `app_healthy`, `app_build_info`). Both sources report a per-route breakdown (`by_path`: requests, errors, p95), which the latency diagnosis uses to name the slow endpoint: the route furthest above its own baseline if one regressed, else the slowest. Prometheus traffic queries are scoped to the running release: they match the `version` from `app_build_info`, so a rolled-back release's 5xx (on its own series) stop counting against the release that replaced it, and the range is cut at `app_deployed_at_seconds`, so a rollback to a version that ran before does not pick up that version's older samples. Right after a deploy the range is short and the counts stay under `min_requests` until there is data; `app_healthy` still flags a bad release at once. A scrape target that is down (`up == 0`) is reported as unhealthy, so a caller that starts the service must wait for a fresh scrape (`wait_until_scraped`) before it trusts the source; a Prometheus that cannot answer skips the poll instead of raising an anomaly. Captured exceptions always come from the service's error feed, and an unreachable feed does not suppress the anomaly. A latency anomaly likewise carries a summary of the slow route's request traces (see Tracing) when they can be read. |
| Tracing | `tracing.py` | Reduces the slowest traces of the slow route (`/internal/traces`) to a summary on the incident: share of request time per operation (self time, so a parent is not blamed for its children) and the N+1 pattern. N+1 means at least 3 calls to one operation from the same source line under the same parent span, made one after the other (parallel fan-out does not count), that take at least half of the request time. |
| Triage | `agents/triage.py` | Fingerprints anomalies (exception type + top frame, or version), folds duplicates into the open incident, sets severity, enforces the open-incident cap. |
| Diagnosis | `agents/diagnosis.py`, `reasoner.py`, `signatures.py`, `batching.py` | Claude (`claude-opus-5-5`, structured outputs, server-side refusal fallback) or the deterministic rules engine. Output: category, root cause, action, and a pytest repro. For an N+1 the rules engine rewrites the loop to the client's batch call (`batching.py`), and the repro replays a captured request and counts calls instead of measuring time. The rewrite handles one loop shape and only when a batch function `<name>_many` exists; it declines loops that can stop early, keys that depend on anything but the loop variable, and anything else it does not recognise. Then, or when one operation is simply slow, the incident is escalated with the finding. For exceptions, `signatures.py` matches the exception type and finds the failing expression in the syntax tree. A `KeyError` on `x = d[k]` whose next line already checks `x` for None becomes `d.get(k)`; an unknown key in a lookup table, a missing key, an attribute read on None, and a division by zero get a guard that raises the service's `InvalidInput` (HTTP 422). Except for the lookup table, that guard is only written when the captured request shows the bad value under the same field name (or leaves out a field that the request model declares), because a 422 blames the client and takes the error off the 5xx graphs. It also declines when the statement is inside a `try`, the expression is not always evaluated, more than one expression could have raised, or the source line differs from the one that crashed. |
| Repro | `agents/repro.py` | Runs the repro test in a sandbox copy of the repo. It must fail before anything else happens. |
| Fix | `agents/fix.py` | Asks the reasoner for a search/replace patch, then runs the policy check. Retries with sandbox feedback up to `max_fix_attempts`. |
| Verify | `agents/verify.py` | Fresh sandbox: patch + regression test + the full existing suite must pass. |
| Gate | `agents/gate.py`, `approvals.py` | Policy-checks the action and files an approval request. Approvals expire; bots cannot approve unless policy allows it. |
| PR | `agents/pr.py` | Creates `remediation/<incident>` with the fix and the regression test, opens a draft PR (or writes a dry-run PR file). Never merges. |
| Rollback | `agents/rollback.py` | Executes an approved rollback and checks the service recovered. |
| Policy | `policy.py`, `policy.yaml` | Autonomy level, allowed and forbidden actions, editable paths, protected paths (tests, secrets, CI, infra), patch size, forbidden code patterns, rate limits. |
| Sandbox | `sandbox.py` | `local`: temp copy, scrubbed env, dead proxy. `docker`: `--network none`, read-only root, CPU/memory/pid limits. |
| State | `state.py`, `incidents.py`, `approvals.py`, `baseline.py` | Incidents and approval requests are kept in memory for agents and written through to a `StateBackend` on every change: a Redis hash per kind (`<prefix>:state:incidents`, `<prefix>:state:approvals`) when `redis_url` is set. On start the stores reload it, so a restart keeps open incidents, duplicate folding, and pending approvals that a human can still decide. Learned baselines are stored the same way (`<prefix>:state:baselines`, one document per service), saved at most every `save_interval_s` and on a clean stop, so a restart does not re-enter warm-up. Stored baselines that last learned more than `max_age_s` ago (default a day), or that cannot be read, are ignored and learned afresh; an unreachable store never stops monitoring. To make the platform forget a baseline, stop it and `HDEL` the service from that hash. One writer per prefix. |
| Recovery | `recovery.py` | On start, every non-terminal incident the bus is not already re-delivering is re-driven by publishing the event for its current stage (diagnose, reproduce, fix, verify, file approval). A pending approval is left alone. An approved action that did not finish, an expired approval, or a restart mid-rollback is escalated, never re-executed. At most `recovery.max_resumes` resumes per incident, then escalation. |
| Control plane | `api.py` | `GET /incidents`, `GET /approvals`, `POST /approvals/{id}/decision`, `GET /audit`. |
| Demo service | `demo_service/` | FastAPI checkout API with a latent bug (unknown coupon → `KeyError` → 500), an N+1 against its inventory database, injectable latency per database call, and a bad-release toggle. Requests are traced with the OpenTelemetry SDK (`app/tracing.py`): a server span per request and a client span per database call, tagged with the calling source line; recent traces are served on `/internal/traces`, including request bodies up to 4 KB. Exports Prometheus metrics on `/metrics`: `http_requests_total{version,method,path,code}`, `http_request_duration_seconds{version,method,path}` histogram (route templates as `path`, so label cardinality is bounded; `version` is the running release), `app_build_info{version,previous_version}`, `app_deployed_at_seconds`, `app_healthy`. Counters restart on deploy, like a new process. The routes the platform alerts on (`POST /checkout` 200/422/500, `GET /health` 200/503) are exported at zero before their first request and again after each reset: `increase()` needs two samples per series, so a burst of 500s on a series whose first scrape already reads 12 would otherwise count as zero. |

## Guardrails, in order

1. Reasoner output is untrusted. Logs and request bodies go to the model as data, never instructions.
2. A fix is only attempted after the bug is reproduced in a sandbox.
3. Patches are limited to allowed paths, small, free of forbidden patterns, and may not touch existing tests.
4. A patch is only proposed after the regression test and the full suite pass in a fresh sandbox.
5. Every outward action (PR, rollback) needs a recorded human approval; merges and deploys are forbidden outright.
6. Policy is re-checked at execution time (rate limits can change while an approval waits).
7. A restart never re-executes an approved action and never re-files a pending approval; interrupted actions go to a human, and automatic resumes are capped per incident.
8. Everything is in the audit log, including who approved what.

## Assumptions (v1)

- Metrics can come from Prometheus (`--prometheus`) or, with no infrastructure, from the service's own window. Captured exceptions and traces still come from the service; in production that is a log/trace pipeline (Loki, Sentry, OpenTelemetry) behind the same small interface.
- The target repo is a local git working copy. PRs go to GitHub when `GITHUB_TOKEN` and a repo are configured, otherwise they are written as dry-run files.
- Rollback calls the service's admin endpoint. In production this is Argo Rollouts, Kubernetes or the deploy system's API.
- Work that was mid-pipeline when the process died is resumed on start (see Recovery). Stages are re-run, not checkpointed inside: a fix stage interrupted halfway is run again and counts as another attempt.
- A captured request (from an exception or a slow trace) is replayed in the regression test, so its body ends up in the pull request. A service with personal data in requests must redact it before capture.
- The batch rewrite trusts the `<name>_many` convention: one result per key, in key order. The suite and the human reviewer are the check on that.
- The exception rules link a request field to the crash by name, not by data flow. A server-side value that shares a name with a bad request field would be blamed on the client; the pull request states the assumption so the reviewer can catch it.
- The rules engine only fixes known signatures (KeyError, None attribute access, ZeroDivisionError and N+1 loops, in the shapes described above). Everything else needs Claude or a human.

## Plan

See [ROADMAP.md](ROADMAP.md).
