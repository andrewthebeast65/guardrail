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
| Event bus | `remediator/bus.py` | `InMemoryBus` (tests, demo) and `RedisStreamsBus` (XADD / XREADGROUP / XACK consumer groups, crash re-delivery). Failed handlers go to `bus.dead_letter`. |
| Monitor | `agents/monitor.py` | Polls `/internal/metrics`; thresholds on error rate, p95 latency, health; tags errors right after a deploy as `deploy_regression`. Cooldown per anomaly kind. |
| Triage | `agents/triage.py` | Fingerprints anomalies (exception type + top frame, or version), folds duplicates into the open incident, sets severity, enforces the open-incident cap. |
| Diagnosis | `agents/diagnosis.py`, `reasoner.py` | Claude (`claude-opus-5-5`, structured outputs, server-side refusal fallback) or the deterministic rules engine. Output: category, root cause, action, and a pytest repro. |
| Repro | `agents/repro.py` | Runs the repro test in a sandbox copy of the repo. It must fail before anything else happens. |
| Fix | `agents/fix.py` | Asks the reasoner for a search/replace patch, then runs the policy check. Retries with sandbox feedback up to `max_fix_attempts`. |
| Verify | `agents/verify.py` | Fresh sandbox: patch + regression test + the full existing suite must pass. |
| Gate | `agents/gate.py`, `approvals.py` | Policy-checks the action and files an approval request. Approvals expire; bots cannot approve unless policy allows it. |
| PR | `agents/pr.py` | Creates `remediation/<incident>` with the fix and the regression test, opens a draft PR (or writes a dry-run PR file). Never merges. |
| Rollback | `agents/rollback.py` | Executes an approved rollback and checks the service recovered. |
| Policy | `policy.py`, `policy.yaml` | Autonomy level, allowed and forbidden actions, editable paths, protected paths (tests, secrets, CI, infra), patch size, forbidden code patterns, rate limits. |
| Sandbox | `sandbox.py` | `local`: temp copy, scrubbed env, dead proxy. `docker`: `--network none`, read-only root, CPU/memory/pid limits. |
| State | `state.py`, `incidents.py`, `approvals.py` | Incidents and approval requests are kept in memory for agents and written through to a `StateBackend` on every change: a Redis hash per kind (`<prefix>:state:incidents`, `<prefix>:state:approvals`) when `redis_url` is set. On start the stores reload it, so a restart keeps open incidents, duplicate folding, and pending approvals that a human can still decide. One writer per prefix. |
| Control plane | `api.py` | `GET /incidents`, `GET /approvals`, `POST /approvals/{id}/decision`, `GET /audit`. |
| Demo service | `demo_service/` | FastAPI checkout API with a latent bug (unknown coupon → `KeyError` → 500), injectable inventory latency, and a bad-release toggle. |

## Guardrails, in order

1. Reasoner output is untrusted. Logs and request bodies go to the model as data, never instructions.
2. A fix is only attempted after the bug is reproduced in a sandbox.
3. Patches are limited to allowed paths, small, free of forbidden patterns, and may not touch existing tests.
4. A patch is only proposed after the regression test and the full suite pass in a fresh sandbox.
5. Every outward action (PR, rollback) needs a recorded human approval; merges and deploys are forbidden outright.
6. Policy is re-checked at execution time (rate limits can change while an approval waits).
7. Everything is in the audit log, including who approved what.

## Assumptions (v1)

- The service exposes its own metrics and captured exceptions. In production this would be Prometheus plus a log/trace pipeline (Loki, Sentry, OpenTelemetry); the monitor talks to one small interface so it can be swapped.
- The target repo is a local git working copy. PRs go to GitHub when `GITHUB_TOKEN` and a repo are configured, otherwise they are written as dry-run files.
- Rollback calls the service's admin endpoint. In production this is Argo Rollouts, Kubernetes or the deploy system's API.
- State is durable with Redis, but work that was mid-pipeline when the process died (e.g. an incident left in `diagnosing`) is not re-driven automatically yet; the incident and its timeline are kept for a human.
- The rules engine only fixes known signatures (KeyError on a lookup table today). Everything else needs Claude or a human.

## Plan

See [ROADMAP.md](ROADMAP.md).
