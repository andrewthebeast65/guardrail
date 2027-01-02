# guardrail

Guardrail is an autonomous DevOps and incident remediation platform. A set of agents on an event bus
watch microservices, diagnose production anomalies (500s, latency spikes, failed
deploys), reproduce bugs in a sandbox, and submit verified pull requests, all behind
policy guardrails and human approval gates.

```
anomaly → incident → diagnosis → reproduce (must fail) → fix → verify (must pass)
        → policy check → human approval → draft PR  (or rollback, or escalate)
```

## Quick start

```bash
pip install -e ".[dev]"
pytest -q                                            # unit + end-to-end tests
python -m remediator.demo --auto-approve --reasoner rules
```

The demo starts two services, a storefront and the checkout service it calls, and the platform. Then it
breaks checkout three ways:

1. **Latent bug.** An unknown coupon makes `/checkout` return 500. The platform reproduces it with a
   generated regression test, patches `app/pricing.py` to return 422 instead, verifies the full suite,
   and (after approval) commits a `remediation/<incident>` branch with the fix and the test.
2. **Bad deploy.** Release 1.5.0 fails health checks. The platform proposes a rollback to 1.4.0,
   executes it after approval, and then watches 1.4.0 under live traffic. Only a clean window makes the
   incident mitigated; a restored release that misbehaves, or gets too little traffic to tell, is
   escalated (`canary` in `policy.yaml`; the demo uses a shorter window). Every storefront order fails
   too. The platform links that incident to checkout's instead of treating it as a second problem, and
   closes it once the storefront's own traffic is clean.
3. **Latency.** The inventory database slows down, and `/checkout` calls it once per item. The platform
   finds the N+1 in the request traces, reproduces it by counting calls, and proposes a patch to
   `app/inventory.py` that makes one batched call. Slowness with no such pattern in the code is
   escalated to a human, naming the operation that takes the time.

Without Claude, a rules engine writes the fixes. For exceptions it handles missing dict keys, attribute
access on None and division by zero, and only when the captured request shows that the client sent the
bad value; anything else is reproduced and then escalated. An unreachable dependency (connection refused,
timeout) is escalated as an outage. See `remediator/signatures.py`.

The monitor learns what normal looks like for each signal (an EWMA baseline of error rate and p95
latency, optionally per hour of day), for the service and for each busy route, and fires on a step
well above it, even under the static thresholds. Those thresholds stay as hard ceilings, so a cold
start or a service that was broken from the start is still caught. With `--redis`, baselines survive
a restart. See `remediator/baseline.py`.

### Several services

Pass further services to `build()`, and say which ones each of them calls:

```python
build(checkout, "path/to/checkout",
      peers=[Service(storefront, "path/to/storefront", depends_on=["checkout"])])
```

Each has its own baselines, source repository and sandbox; they share one policy and its rate limits. When
a service fails, its incident is linked to a dependency's only if the captured errors or traces blame that
dependency and it has a current incident that explains the failure. Two services failing at the same time
is not enough. The services pass on W3C trace context (`traceparent`), so the linked incident also names the
exact requests in the dependency that failed or were slow, with their exceptions. Without such an incident, the caller is diagnosed on its own after a short wait
(`correlation` in `policy.yaml`).

`depends_on` is checked against the calls seen in traces. `curl localhost:8100/dependencies` lists, per
service, the calls that are missing from it (`undeclared`) and the declared ones never seen (`not_seen`).

### Running it for real

The demo is a script. To watch services that are already running, describe them in a config file:

```yaml
# guardrail.yaml
policy: policy.yaml
services:
  - name: checkout
    url: http://checkout.shop:8080
    git: { url: https://github.com/acme/checkout.git, branch: main }   # cloned on start; or `path:`
    github_repo: acme/checkout      # with GITHUB_TOKEN set, fixes become draft pull requests
  - name: storefront
    url: http://storefront.shop:8080
    path: /srv/src/storefront       # a working copy that you maintain
    depends_on: [checkout]
```

```bash
REMEDIATOR_REDIS_URL=redis://localhost:6379/0 python -m remediator.serve --config guardrail.yaml
```

The services need the endpoints that the demo services have (`/internal/errors`, `/internal/traces` and, unless
`prometheus_url` is set, `/internal/metrics`; rollbacks call `/internal/rollback`). Nothing is approved
automatically in this mode, and a misspelled setting or a missing policy file stops it from starting.
With Claude as the reasoner it also insists on `sandbox: docker`: the local sandbox shares the machine with the
control plane, so a test written by a model could approve its own pull request. All settings are in
`remediator/serve.py`.

### Kubernetes

`deploy/helm/guardrail` installs the platform and, for trying it out, both demo services. No images are
published yet, so build them first. On [kind](https://kind.sigs.k8s.io):

```bash
docker build -t guardrail:0.1.0 . && docker build -f Dockerfile.demo -t guardrail-demo:0.1.0 .
kind create cluster --name guardrail
kind load docker-image --name guardrail guardrail:0.1.0 guardrail-demo:0.1.0
helm install guardrail deploy/helm/guardrail -n guardrail --create-namespace --set demo.enabled=true
kubectl -n guardrail port-forward guardrail-0 8100      # then open http://localhost:8100
```

List your own services under `config.services` and change guardrails under `policy` (merged over
`policy.yaml`); tokens come from a Secret named in `existingSecret`. Inside the cluster nothing can connect to
the control plane or to the platform's Redis, so whoever may port-forward to the pod may approve. To give
approvers a URL, add an authenticating proxy to the pod with `authProxy`. Tests run in the platform's own pod
(the local sandbox), so the chart uses the rules engine by default, and the image has to contain your services'
test dependencies.

`python deploy/kind/smoke.py` checks all of this on a kind cluster, from a failing request to the committed
fix, including the loss of the pod while an approval is pending. CI runs it on every push.

### Deciding by hand

Run without `--auto-approve` to decide by hand. Open <http://localhost:8100> for the web UI: the
incidents, each one's diagnosis, timeline and proposed diff, and Approve and Deny buttons. The same
decisions can be made through the JSON API:

```bash
curl localhost:8100/approvals
curl -X POST localhost:8100/approvals/<id>/decision \
     -H 'content-type: application/json' -d '{"approved": true, "approver": "you"}'
```

### Options

| Flag | Effect |
|---|---|
| `--reasoner claude` | Use Claude (`claude-opus-5-5`) for diagnosis and fixes. Needs `ant auth login` or `ANTHROPIC_API_KEY`. `auto` picks Claude when credentials are present. |
| `--redis redis://localhost:6379/0` | Use the Redis Streams bus and keep incidents, approvals and learned baselines in Redis, so they survive a platform restart (`docker compose up redis`). On restart, unacked events are re-delivered and incidents left mid-pipeline are resumed. |
| `--prometheus http://localhost:9090` | Read service health from Prometheus with PromQL instead of the services' own `/internal/metrics`. `docker compose up prometheus` scrapes the demo services' `/metrics` every 2 s (`deploy/prometheus.yml`). `--prometheus-job` sets checkout's scrape job name (default `checkout`). Queries are scoped to the running release, so a rolled-back release's errors do not count against its replacement. The demo waits for Prometheus' first scrape of the fresh service, and of each new release, before it sends traffic. CI runs this mode against a real `prom/prometheus` container. |
| `--sandbox docker` | Run tests in a locked-down container: no network, read-only root, no capabilities, your uid, CPU/memory/pid limits. Build the image first with `docker compose build sandbox-image`; the platform refuses to start without it. CI runs the isolation tests and the full demo in this mode. |
| `--control-url https://guardrail.example` | Address of the control plane as approvers reach it, used in notifications. Requests for any host other than this one and localhost are refused. Default `http://localhost:<control-port>`. |

Set `GITHUB_TOKEN` and give the service a `github_repo` to open real draft PRs; otherwise PRs are
written to `.remediator/prs/` in the target repo.

### Notifications

Set either or both of these to hear about approval requests, reminders and escalations:

```bash
export REMEDIATOR_SLACK_WEBHOOK_URL=https://hooks.slack.com/services/...   # Slack incoming webhook
export REMEDIATOR_WEBHOOK_URL=https://ops.example/hooks/guardrail          # JSON POST to anything else
export REMEDIATOR_WEBHOOK_SECRET=...                                       # optional: HMAC-signs the JSON
```

An approval message shows the diagnosis, the diff, when the request expires and the `curl` command
that decides it. If nobody has decided 15 minutes before the deadline, one reminder goes out; at the
deadline the request expires, its action is dropped and the incident is escalated (`approval_timeout_s`
and `approval_reminder_s` in `policy.yaml`). The message links to the incident in the web UI, but only informs: nothing is approved by opening a link. Notifications contain
source code (the diff), so point them at a channel that may see it. Receivers can check signatures with
`remediator.notify.verify_signature`.

### Evaluating a reasoner

`evals/` holds recorded incidents whose correct handling is known: client errors, a prompt injection in
a request, a database outage, a bad deploy, an N+1 and others. Each answer is graded on category,
action, suspected files, stated cause, whether its repro fails on the broken service, and whether its fix
survives policy, the full suite and a holdout test the reasoner never sees.

```bash
python -m remediator.evals                     # the rules engine; runs in CI
python -m remediator.evals --reasoner claude   # Claude; calls the API (--model picks another model)
```

The rules engine passes 55 of 56 checks. The miss is a documented gap: it will not guess a fix for a
field that no request model declares. Claude has not been scored yet. The exit code is non-zero when a
check fails that is not a listed gap, or when a listed gap starts passing.

To add a case, write `evals/cases/<name>.yaml` and run `python -m remediator.evals --record --case <name>`.
Record again after changing the demo service; a test fails if a recording no longer matches its source.

### Who can approve

The control plane has no login: anyone who can reach its port can decide, and the approver name is
whatever they type. Keep it on localhost, or put it behind a proxy that authenticates people. Other
websites cannot use an approver's browser to decide or to read incidents (see the control plane in
[docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)).

## Layout

```
remediator/          platform: bus, policy, approvals, sandbox, reasoner, agents/, notifications, control-plane API and web UI (ui/)
demo_service/        the monitored checkout service and its own test suite
storefront_service/  a second monitored service, which calls checkout (telemetry.py and tracing.py are symlinks to checkout's)
policy.yaml          guardrails
evals/               recorded incidents with expected diagnoses, for scoring a reasoner
deploy/              Helm chart, kind smoke test, and the Prometheus scrape config for docker compose
Dockerfile*          images: the platform, the demo services (.demo) and the Docker sandbox (.sandbox)
docs/                architecture and roadmap
tests/               policy, bus, fix rules, state, restart recovery (in-memory and Redis), sandbox isolation (Docker), Prometheus monitoring, notifications, approval deadlines, canary analysis, cross-service correlation and trace context, reasoner evals, control plane, server config and lifecycle, Helm chart, and end-to-end pipeline tests
```

See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for the design and guardrails.
