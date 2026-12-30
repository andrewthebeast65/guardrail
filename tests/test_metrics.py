"""Prometheus-backed monitoring.

`FakePrometheus` scrapes the real demo service's /metrics and answers exactly the PromQL
shapes `PrometheusMetricsSource` sends, with Prometheus semantics, evaluated at the time of
the newest scrape: a range `[Ns]` selects the scrapes in the last N seconds; `increase()` sums
each series' deltas between consecutive samples in the range, treating a drop as a counter
reset (so a series that vanishes and comes back still counts what it gained before it left);
a series with a single sample in the range has no baseline and contributes nothing, as in a
real server; label matchers (`=`, `=~`) filter series and `sum by (...)` groups them; and
`histogram_quantile` interpolates linearly inside the bucket. So these tests check the
exporter, the queries and the snapshot mapping together, without a Prometheus server.
"""
import asyncio
import json
import math
import re
import time
import urllib.parse

import pytest

from app.telemetry import BUCKETS_S
from remediator.agents.monitor import Thresholds
from remediator.metrics import MetricsUnavailable, PrometheusMetricsSource, ServiceMetricsSource
from remediator.orchestrator import build
from remediator.policy import CanaryPolicy, Policy
from remediator.reasoner import RuleReasoner
from remediator.service_client import TestClientServiceClient

SAMPLE = re.compile(r"^([a-zA-Z_:][a-zA-Z0-9_:]*)(\{.*\})?\s+(\S+)$")
LABEL = re.compile(r'([a-zA-Z_][a-zA-Z0-9_]*)="((?:[^"\\]|\\.)*)"')
MATCHER = re.compile(r'([a-zA-Z_][a-zA-Z0-9_]*)(=~|=)"((?:[^"\\]|\\.)*)"')
RANGE_SELECTOR = re.compile(r"(\w+)\{([^}]*)\}\[(\d+)s\]")
GROUP_BY = re.compile(r"sum by \(([^)]*)\)")


def parse(text):
    out = []
    for line in text.splitlines():
        if line and not line.startswith("#"):
            m = SAMPLE.match(line)
            out.append((m.group(1), dict(LABEL.findall(m.group(2) or "")), float(m.group(3))))
    return out


def vector(*samples):
    return {"status": "success", "data": {"resultType": "vector",
                                          "result": [{"metric": m, "value": [0, str(v)]} for m, v in samples]}}


def matches(labels, matchers):
    for name, op, value in matchers:
        have = labels.get(name, "")
        if op == "=" and have != value or op == "=~" and not re.fullmatch(value, have):
            return False
    return True


class FakePrometheus:
    """Prometheus stand-in for one job, evaluating queries at its newest scrape."""

    def __init__(self, service, job="checkout"):
        self.service, self.job = service, job
        self.scrapes = []  # (timestamp, samples), oldest first
        self.up = True
        self.queries = []
        self.last_up_at = None  # time of the last successful scrape

    def scrape(self, at=None):
        if self.up:
            at = at if at is not None else 1000.0 + len(self.scrapes)
            self.scrapes.append((at, parse(self.service.get("/metrics").text)))
            self.last_up_at = at

    def _increase(self, name, matchers, range_s, group_by=()):
        """sum by (group_by) (increase(name{matchers}[range_s])) -> {group labels: value}."""
        now = self.scrapes[-1][0]
        window = [samples for at, samples in self.scrapes if at > now - range_s]
        series = {}  # labels -> values in the range, oldest first
        for samples in window:
            for n, labels, v in samples:
                if n == name and matches(labels, matchers):
                    series.setdefault(tuple(sorted(labels.items())), []).append(v)
        groups = {}
        for key, values in series.items():
            if len(values) < 2:
                continue  # no baseline in the range
            inc = sum(b - a if b >= a else b for a, b in zip(values, values[1:]))
            labels = dict(key)
            g = tuple((k, labels.get(k, "")) for k in group_by)
            groups[g] = groups.get(g, 0.0) + inc
        return groups

    def _quantile(self, q, matchers, range_s, group_by):
        buckets = self._increase("http_request_duration_seconds_bucket", matchers, range_s,
                                 tuple(group_by) + ("le",))
        by_group = {}
        for key, count in buckets.items():
            labels = dict(key)
            le = float(labels.pop("le"))
            by_group.setdefault(tuple(labels.items()), []).append((le, count))
        out = []
        for group, counts in by_group.items():
            counts.sort()
            total = counts[-1][1]
            value = math.nan
            if total > 0:
                rank, prev_le, prev_c = q * total, 0.0, 0.0
                for le, c in counts:
                    if c >= rank:
                        value = prev_le if math.isinf(le) else prev_le + (le - prev_le) * (rank - prev_c) / (c - prev_c)
                        break
                    prev_le, prev_c = le, c
            out.append((dict(group), value))
        return vector(*out)

    def get(self, url):
        query = urllib.parse.parse_qs(urllib.parse.urlparse(url).query)["query"][0]
        self.queries.append(query)
        assert f'job="{self.job}"' in query
        last = self.scrapes[-1][1] if self.scrapes else []
        if query.startswith("max(timestamp(up{"):
            return vector(({}, self.last_up_at)) if self.up and self.last_up_at else vector()
        if query.startswith("max(up{"):
            return vector(({}, 1 if self.up else 0)) if self.scrapes else vector()
        if not self.up:
            return vector()  # stale series
        sel = RANGE_SELECTOR.search(query)
        if sel:
            name, matchers, range_s = sel.group(1), MATCHER.findall(sel.group(2)), int(sel.group(3))
            matchers = [m for m in matchers if m[0] != "job"]
            group = GROUP_BY.search(query)
            group_by = [g.strip() for g in group.group(1).split(",")] if group else []
            if query.startswith("histogram_quantile("):
                q = float(query[len("histogram_quantile("):].split(",")[0])
                return self._quantile(q, matchers, range_s, [g for g in group_by if g != "le"])
            if name == "http_requests_total" and query.startswith(("sum(increase(", "sum by (")):
                return vector(*[(dict(k), v) for k, v in self._increase(name, matchers, range_s, group_by).items()])
        for gauge, agg in (("app_healthy", min), ("app_deployed_at_seconds", max)):
            if query.startswith(f"{agg.__name__}({gauge}{{"):
                vals = [v for n, _, v in last if n == gauge]
                return vector(({}, agg(vals))) if vals else vector()
        if query.startswith("app_build_info{"):
            return vector(*[({**l, "__name__": n, "job": self.job}, v) for n, l, v in last if n == "app_build_info"])
        return {"status": "error", "errorType": "bad_data", "error": f"unsupported query {query}"}


def send(service, n, coupon=None):
    for _ in range(n):
        service.post("/checkout", json={"items": [{"sku": "a", "price_cents": 100, "qty": 1}], "coupon": coupon})


@pytest.fixture
def prom(service):
    p = FakePrometheus(service)
    p.scrape()  # baseline before any traffic
    return p


def source(prom, **kw):
    """Source with a clock far past the deploy, so the range is the full window unless a test
    sets `clock` to say otherwise."""
    kw.setdefault("clock", lambda: time.time() + 3600)
    return PrometheusMetricsSource("http://prometheus:9090", window_s=30, http_get=prom.get, **kw)


def test_snapshot_matches_service_window(service, prom):
    send(service, 8)
    send(service, 2, "WINTER25")
    prom.scrape()
    snap = source(prom).snapshot()
    own = ServiceMetricsSource(TestClientServiceClient(service)).snapshot()
    assert snap["source"] == "prometheus" and own["source"] == "service"
    assert (snap["requests"], snap["errors"]) == (own["requests"], own["errors"]) == (10, 2)
    assert snap["error_rate"] == pytest.approx(0.2)
    assert snap["healthy"] is True and snap["version"] == "1.4.0" and snap["previous_version"] is None
    # Both p95s fall on the slowest of the 10 requests, so Prometheus' estimate must lie in the
    # histogram bucket that holds the service's exact value, however slow this machine is.
    bounds = [0.0, *(b * 1000 for b in BUCKETS_S)]
    lo, hi = next((lo, hi) for lo, hi in zip(bounds, bounds[1:]) if own["p95_ms"] <= hi)
    assert lo < snap["p95_ms"] <= hi


def test_queries_are_scoped_and_url_encoded(service, prom):
    send(service, 1)
    prom.scrape()
    src = source(prom, job="checkout", quantile=0.99)
    src.snapshot()
    sent = src.queries(version="1.4.0", range_s=30)
    assert set(prom.queries) == set(sent.values())
    assert "histogram_quantile(0.99," in sent["p95_s"]
    traffic = src.traffic_queries(version="1.4.0", range_s=30).values()
    assert all('{job="checkout",version="1.4.0"' in q and "[30s]" in q for q in traffic)


def test_latency_quantile_from_histogram(service, prom):
    from app import state
    state.FAULTS.update(inventory_latency_ms=60)
    send(service, 5)
    prom.scrape()
    p95 = source(prom).snapshot()["p95_ms"]
    assert 50 < p95 <= 75  # every request is in the (50 ms, 75 ms] bucket


def test_no_traffic_is_zero_not_nan(service, prom):
    prom.scrape()
    snap = source(prom).snapshot()
    assert (snap["requests"], snap["error_rate"], snap["p95_ms"]) == (0, 0.0, 0.0)


def test_scrape_target_down_is_unhealthy(service, prom):
    prom.up = False
    snap = source(prom).snapshot()
    assert snap["healthy"] is False and snap["scrape_up"] is False and snap["version"] is None


def test_unknown_job_and_query_errors_raise_unavailable(service, prom):
    with pytest.raises(MetricsUnavailable, match="no scrape target"):
        source(FakePrometheus(service)).snapshot()  # never scraped

    def failing(url):
        return {"status": "error", "errorType": "bad_data", "error": "parse error"}
    with pytest.raises(MetricsUnavailable, match="parse error"):
        PrometheusMetricsSource("http://p", http_get=failing).snapshot()

    def refused(url):
        raise ConnectionRefusedError("connection refused")
    with pytest.raises(MetricsUnavailable, match="connection refused"):
        PrometheusMetricsSource("http://p", http_get=refused).snapshot()


def test_urllib_transport_reads_prometheus_error_bodies(monkeypatch):
    import io
    import urllib.error

    src = PrometheusMetricsSource("http://p:9090")
    body = json.dumps({"status": "error", "errorType": "bad_data", "error": "bad range"}).encode()

    def raise_400(url, timeout):
        raise urllib.error.HTTPError(url, 400, "Bad Request", {}, io.BytesIO(body))
    monkeypatch.setattr(src._opener, "open", raise_400)
    with pytest.raises(MetricsUnavailable, match="bad range"):
        src.snapshot()


def test_burst_before_first_scrape_of_a_series_is_invisible(service, prom):
    """Why the service declares its routes at zero: an undeclared series that first appears
    mid-burst has no baseline, so Prometheus (and this fake) report no increase for it."""
    for _ in range(12):
        service.get("/no-such-route")  # 404s on an undeclared series
    send(service, 12, coupon="WINTER25")  # 500s on the declared /checkout series
    prom.scrape()
    snap = source(prom).snapshot()
    assert snap["requests"] == 12 and snap["errors"] == 12


def test_wait_until_scraped_returns_once_a_fresh_scrape_lands(service, prom):
    now = [2000.0]
    scrapes_due = iter([None, None, 2001.5])

    def fake_sleep(s):
        now[0] += s
        at = next(scrapes_due)
        if at is not None:
            prom.scrape(at=at)
    src = source(prom)
    assert src.wait_until_scraped(since=2000.0, timeout_s=10, poll_s=0.5,
                                  clock=lambda: now[0], sleep=fake_sleep) == 2001.5
    assert any(q.startswith('max(timestamp(up{job="checkout"} == 1))') for q in prom.queries)


def test_wait_until_scraped_times_out_while_target_is_down(service, prom):
    prom.up = False
    now = [2000.0]

    def fake_sleep(s):
        now[0] += s
    with pytest.raises(MetricsUnavailable, match="has not scraped"):
        source(prom).wait_until_scraped(since=2000.0, timeout_s=3, poll_s=1,
                                        clock=lambda: now[0], sleep=fake_sleep)


def test_wait_until_scraped_ignores_scrapes_from_before_the_start(service, prom):
    now = [5000.0]  # prom's baseline scrape is far older than this service start

    def fake_sleep(s):
        now[0] += s
    with pytest.raises(MetricsUnavailable):
        source(prom).wait_until_scraped(since=5000.0, timeout_s=1, poll_s=0.5,
                                        clock=lambda: now[0], sleep=fake_sleep)


def test_per_route_breakdown(service, prom):
    from app import state
    state.FAULTS.update(inventory_latency_ms=60)
    send(service, 4)
    send(service, 2, "WINTER25")  # unknown coupon: 500 before the slow inventory call
    for _ in range(3):
        service.get("/health")
    prom.scrape()
    snap = source(prom).snapshot()
    by_path = snap["by_path"]
    assert set(by_path) == {"/checkout", "/health"}  # declared routes with no traffic are left out
    assert (by_path["/checkout"]["requests"], by_path["/checkout"]["errors"]) == (6, 2)
    assert (by_path["/health"]["requests"], by_path["/health"]["errors"]) == (3, 0)
    assert snap["requests"] == 9 and snap["errors"] == 2
    assert 50 < by_path["/checkout"]["p95_ms"] <= 75
    assert by_path["/health"]["p95_ms"] <= 5.0


def test_rolled_back_release_errors_do_not_count(service, prom):
    """After a rollback, the bad release's 5xx are on series labelled with the bad version, so
    they no longer read as errors (or a fresh deploy_regression) of the restored release."""
    service.post("/internal/deploy", json={"version": "1.5.0", "bad": True})
    prom.scrape()
    send(service, 8)  # all 500
    prom.scrape()
    src = source(prom)
    assert src.snapshot()["errors"] == 8
    service.post("/internal/rollback", json={"to_version": "1.4.0"})
    prom.scrape()
    send(service, 6)
    prom.scrape()
    snap = src.snapshot()
    assert snap["version"] == "1.4.0" and snap["previous_version"] == "1.5.0"
    assert (snap["requests"], snap["errors"]) == (6, 0)
    # the same window without the release scope still holds the bad release's 500s
    unscoped = prom.get("http://p/api/v1/query?" + urllib.parse.urlencode(
        {"query": src.traffic_queries(version=None, range_s=30)["errors_by_path"]}))
    assert sum(float(r["value"][1]) for r in unscoped["data"]["result"]) == 8


def test_range_never_reaches_back_past_the_deploy(service):
    """A rollback returns to a version that ran before, whose own series still hold samples
    from before the bad deploy. Cutting the range at the deploy keeps them out."""
    from app import state
    prom = FakePrometheus(service)
    start = time.time()
    prom.scrape(at=start - 40)
    send(service, 6, "WINTER25")  # 1.4.0's own 500s, before the next deploy
    prom.scrape(at=start - 35)
    service.post("/internal/deploy", json={"version": "1.4.1"})
    prom.scrape(at=start - 30)
    service.post("/internal/rollback", json={"to_version": "1.4.0"})
    state.KNOWN_GOOD.discard("1.4.1")
    deployed_at = service.get("/internal/metrics").json()["deployed_at"]
    prom.scrape(at=deployed_at + 1)
    send(service, 6)
    prom.scrape(at=deployed_at + 5)

    def at(t):
        return PrometheusMetricsSource("http://p", window_s=60, http_get=prom.get, clock=lambda: t)
    snap = at(deployed_at + 5.5).snapshot()
    assert snap["window_s"] == 6.0
    assert (snap["requests"], snap["errors"]) == (6, 0)
    stale = at(deployed_at + 3600).snapshot()  # a full 60s range would count the old 500s
    assert stale["window_s"] == 60.0 and stale["errors"] == 6


def test_range_is_the_window_cut_at_the_deploy():
    src = PrometheusMetricsSource("http://p", window_s=30, clock=lambda: 1000.0)
    assert src.range_s(None) == 30 and src.range_s(0.0) == 30
    assert src.range_s(900.0) == 30
    assert src.range_s(987.5) == 13       # rounded up to whole seconds
    assert src.range_s(1000.0) == 1       # never an empty range
    assert src.range_s(1005.0) == 1       # service clock ahead of ours


def test_promql_label_values_are_quoted(service, prom):
    src = PrometheusMetricsSource("http://p", job='check"out\\', http_get=prom.get)
    assert 'up{job="check\\"out\\\\"}' in src.release_queries()["up"]
    assert 'version="1.4.0-\\"rc\\""' in src.traffic_queries(version='1.4.0-"rc"')["p95_s"]


def test_invalid_quantile_rejected():
    with pytest.raises(ValueError):
        PrometheusMetricsSource("http://p", quantile=95)


# --- the monitor and the pipeline on Prometheus -----------------------------------------------

def make(repo, service, prom, **thresholds):
    p = build(TestClientServiceClient(service), repo, policy=Policy(canary=CanaryPolicy(window_s=0.01, min_requests=5)),
              reasoner=RuleReasoner(),
              thresholds=Thresholds(**{"min_requests": 5, "cooldown_s": 0, **thresholds}),
              metrics=source(prom))
    return p


def test_bad_deploy_detected_from_prometheus_and_rolled_back(repo, service, prom):
    async def run():
        p = make(repo, service, prom)
        assert p.monitor.metrics.name == "prometheus"
        await p.start(poll=False)
        service.post("/internal/deploy", json={"version": "1.5.0", "bad": True})
        send(service, 6)
        prom.scrape()
        assert await p.monitor.check_once() == ["deploy_regression"]
        await p.ctx.bus.drain()
        [apr] = p.ctx.approvals.pending()
        assert apr.action == "rollback" and apr.details["to_version"] == "1.4.0"
        await p.ctx.approvals.decide(apr.id, True, "alice")
        await p.ctx.bus.drain()
        [inc] = p.ctx.incidents.all()
        await p.canary.check_once()  # Prometheus still has the bad release's last scrape
        assert inc.state == "canary" and inc.context["canary"]["last"]["verdict"] == "waiting"
        prom.scrape()
        send(service, 8)
        prom.scrape()
        await p.canary.check_once()
        await asyncio.sleep(0.02)
        await p.canary.check_once()
        await p.stop()
        return p

    p = asyncio.run(run())
    [inc] = p.ctx.incidents.all()
    assert inc.state == "mitigated"
    assert inc.context["metrics"]["source"] == "prometheus"


def test_code_bug_detected_from_prometheus_keeps_stack_traces(repo, service, prom):
    async def run():
        p = make(repo, service, prom)
        await p.start(poll=False)
        send(service, 6, "WINTER25")
        prom.scrape()
        assert await p.monitor.check_once() == ["error_spike"]
        await p.ctx.bus.drain()
        await p.stop()
        return p

    p = asyncio.run(run())
    [inc] = p.ctx.incidents.all()
    assert "KeyError@app/pricing.py" in inc.signature  # errors still come from the service's feed


def test_latency_diagnosis_names_the_slow_route(repo, service, prom):
    async def run():
        from app import state
        p = make(repo, service, prom, p95_ms=40)
        await p.start(poll=False)
        state.FAULTS.update(inventory_latency_ms=60)
        send(service, 6)
        for _ in range(6):
            service.get("/health")
        prom.scrape()
        assert await p.monitor.check_once() == ["latency_spike"]
        await p.ctx.bus.drain()
        await p.stop()
        return p

    p = asyncio.run(run())
    [inc] = p.ctx.incidents.all()
    assert inc.state == "escalated"
    assert "worst on /checkout (p95 " in inc.context["diagnosis"]["summary"]


def test_rollback_does_not_reopen_on_the_restored_release(repo, service, prom):
    async def run():
        p = make(repo, service, prom)
        await p.start(poll=False)
        service.post("/internal/deploy", json={"version": "1.5.0", "bad": True})
        prom.scrape()
        send(service, 8)
        prom.scrape()
        assert await p.monitor.check_once() == ["deploy_regression"]
        await p.ctx.bus.drain()
        [apr] = p.ctx.approvals.pending()
        await p.ctx.approvals.decide(apr.id, True, "alice")
        await p.ctx.bus.drain()
        prom.scrape()
        send(service, 8)
        prom.scrape()
        fired = await p.monitor.check_once()  # 1.4.0, deployed seconds ago, healthy traffic
        await p.canary.check_once()
        await asyncio.sleep(0.02)
        await p.canary.check_once()
        await p.ctx.bus.drain()
        await p.stop()
        return p, fired

    p, fired = asyncio.run(run())
    assert fired == []
    [inc] = p.ctx.incidents.all()
    assert inc.state == "mitigated"


def test_monitor_skips_poll_when_metrics_unavailable(repo, service):
    async def run():
        p = make(repo, service, FakePrometheus(service))  # no scrapes yet: unknown target
        await p.start(poll=False)
        send(service, 6, "WINTER25")
        fired = await p.monitor.check_once()
        await p.stop()
        return p, fired

    p, fired = asyncio.run(run())
    assert fired == [] and p.ctx.incidents.all() == []


def test_unreachable_service_still_raises_anomaly(repo, service, prom):
    class Down:
        name = "checkout"

        def get(self, path):
            raise ConnectionRefusedError("service down")

        post = get

    async def run():
        p = build(Down(), repo, policy=Policy(), reasoner=RuleReasoner(),
                  thresholds=Thresholds(min_requests=5, cooldown_s=0), metrics=source(prom))
        await p.start(poll=False)
        prom.up = False
        fired = await p.monitor.check_once()
        await p.ctx.bus.drain()
        await p.stop()
        return p, fired

    p, fired = asyncio.run(run())
    assert fired == ["error_spike"]
    [inc] = p.ctx.incidents.all()
    assert inc.severity == "sev1" and inc.context["errors"] == []
