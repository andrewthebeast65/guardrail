# Roadmap

Each item is a self-contained increment: code, tests, and docs together. Checked items are done.

## v0.1 (scaffold)
- [x] Demo checkout service with fault injection and telemetry endpoints
- [x] Event bus: in-memory and Redis Streams, dead-letter topic, audit log
- [x] Agents: monitor, triage, diagnosis, repro, fix, verify, gate, PR, rollback
- [x] Policy engine and approval gate with control-plane API
- [x] Local and Docker sandboxes
- [x] Claude reasoner with rules fallback
- [x] End-to-end demo and tests, CI workflow

## Next
- [x] Persist incidents and approvals in Redis so the platform survives restarts
- [x] Re-drive in-flight work after a restart: stable Redis consumer names with XAUTOCLAIM, and resume incidents stuck mid-pipeline
- [x] Prometheus `/metrics` exporter on the demo service and a Prometheus-backed monitor
- [x] Run the Prometheus-backed demo against a real Prometheus server in CI (today the PromQL is checked against a scraping fake)
- [x] Scope Prometheus queries to the running release (or a shorter post-rollback window) so 5xx from a rolled-back release stop reading as a live `deploy_regression`, and export per-route breakdowns so latency diagnosis can name the slow endpoint
- [x] EWMA / seasonal baseline anomaly detection instead of static thresholds (static thresholds kept as hard SLO ceilings)
- [x] Persist learned baselines in the state backend so a restart does not re-enter warm-up, and learn per-route baselines from `by_path`
- [x] Latency diagnosis: per-span timings from OpenTelemetry, N+1 detection, rule-based fix
- [x] Rules: more fix signatures (None attribute access, ZeroDivisionError, missing dict key via .get)
- [x] Verify Docker sandbox end to end in CI
- [x] Slack/webhook notifier for approval requests and escalations
- [x] Remind approvers before an approval request expires, and escalate the incident when it does
- [x] Web UI for incidents, timelines, diffs and one-click approve/deny
- [x] Canary analysis before declaring a rollback successful
- [x] Reasoner eval set: recorded incidents with expected diagnoses, graded through the sandbox and a holdout test
- [ ] Run the eval set against Claude, publish the scores next to the rules engine's, and add the cases it gets wrong
- [x] Second demo service and cross-service correlation (dependency graph)
- [x] Follow correlation across services with trace context (`traceparent`), so a caller's slow or failed request names the exact request in the dependency, and check `depends_on` against the calls seen in traces
- [x] Kubernetes deployment (Helm chart) for the platform and demo service, with a long-running server entry point (`python -m remediator.serve`)
- [ ] Kubernetes sandbox runner: one locked-down Job per test run (no network, no credentials), so that the Claude reasoner can run in a cluster
- [ ] Refresh a service's clone while the platform runs, so that diagnosis reads the source of the release that is deployed
- [ ] Publish the platform and demo images from CI and point the chart at them
- [ ] Load generator scenarios and a recorded demo GIF for the README
