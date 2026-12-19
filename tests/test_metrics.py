"""Prometheus-backed monitoring.

`FakePrometheus` scrapes the real demo service's /metrics and answers exactly the PromQL
shapes `PrometheusMetricsSource` sends, with Prometheus semantics: `increase()` over the
window is the per-series delta between the oldest and newest scrape in it (a series missing
from the oldest scrape has no baseline and contributes nothing, as in a real server), and
`histogram_quantile` interpolates linearly inside the bucket. So these tests check the exporter, the queries and
the snapshot mapping together, without a Prometheus server.
"""
import asyncio
import json
import math
import re
import urllib.parse

import pytest

from remediator.agents.monitor import Thresholds
from remediator.metrics import MetricsUnavailable, PrometheusMetricsSource, ServiceMetricsSource
from remediator.orchestrator import build
from remediator.policy import Policy
from remediator.reasoner import RuleReasoner
from remediator.service_client import TestClientServiceClient

SAMPLE = re.compile(r"^([a-zA-Z_:][a-zA-Z0-9_:]*)(\{.*\})?\s+(\S+)$")
LABEL = re.compile(r'([a-zA-Z_][a-zA-Z0-9_]*)="((?:[^"\\]|\\.)*)"')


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


class FakePrometheus:
    """Two-scrape Prometheus stand-in for one job."""

    def __init__(self, service, job="checkout"):
        self.service, self.job = service, job
        self.scrapes = []  # list of samples, oldest first
        self.up = True
        self.queries = []
        self.last_up_at = None  # time of the last successful scrape

    def scrape(self, at=None):
        if self.up:
            self.scrapes.append(parse(self.service.get("/metrics").text))
            self.last_up_at = at if at is not None else 1000.0 + len(self.scrapes)

    def _delta(self, name, pred=lambda labels: True):
        def series(scrape):
            return {tuple(sorted(l.items())): v for n, l, v in scrape if n == name and pred(l)}
        old, new = series(self.scrapes[0]), series(self.scrapes[-1])
        # increase() needs two samples per series: one that only appears in the newest scrape
        # counts as nothing. A drop means the counter reset, so the new value is the increase.
        return sum((v - old[k] if v >= old[k] else v) for k, v in new.items() if k in old)

    def _quantile(self, q):
        les = sorted({l["le"] for n, l, _ in self.scrapes[-1] if n == "http_request_duration_seconds_bucket"},
                     key=float)
        if not les:
            return []
        counts = [(float(le), self._delta("http_request_duration_seconds_bucket", lambda l, le=le: l["le"] == le))
                  for le in les]
        total = counts[-1][1]
        if total == 0:
            return vector(({}, "NaN"))["data"]["result"]
        rank, prev_le, prev_c = q * total, 0.0, 0.0
        for le, c in counts:
            if c >= rank:
                if math.isinf(le):
                    return vector(({}, prev_le))["data"]["result"]
                return vector(({}, prev_le + (le - prev_le) * (rank - prev_c) / (c - prev_c)))["data"]["result"]
            prev_le, prev_c = le, c

    def get(self, url):
        query = urllib.parse.parse_qs(urllib.parse.urlparse(url).query)["query"][0]
        self.queries.append(query)
        assert f'job="{self.job}"' in query
        last = self.scrapes[-1] if self.scrapes else []
        if query.startswith("max(timestamp(up{"):
            return vector(({}, self.last_up_at)) if self.up and self.last_up_at else vector()
        if query.startswith("max(up{"):
            return vector(({}, 1 if self.up else 0)) if self.scrapes else vector()
        if not self.up:
            return vector()  # stale series
        if query.startswith("sum(increase(http_requests_total{") and 'code=~"5.."' in query:
            return vector(({}, self._delta("http_requests_total", lambda l: l["code"].startswith("5"))))
        if query.startswith("sum(increase(http_requests_total{"):
            return vector(({}, self._delta("http_requests_total")))
        if query.startswith("histogram_quantile("):
            q = float(query[len("histogram_quantile("):].split(",")[0])
            return {"status": "success", "data": {"resultType": "vector", "result": self._quantile(q)}}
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
    assert 0 < snap["p95_ms"] <= 5.0  # fast requests land in the first bucket (<= 5 ms)


def test_queries_are_scoped_and_url_encoded(service, prom):
    send(service, 1)
    prom.scrape()
    src = source(prom, job="checkout", quantile=0.99)
    src.snapshot()
    assert set(prom.queries) == set(src.queries().values())
    assert "histogram_quantile(0.99," in src.queries()["p95_s"]
    assert all("[30s]" in q for k, q in src.queries().items() if k in ("requests", "errors", "p95_s"))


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


def test_invalid_quantile_rejected():
    with pytest.raises(ValueError):
        PrometheusMetricsSource("http://p", quantile=95)


# --- the monitor and the pipeline on Prometheus -----------------------------------------------

def make(repo, service, prom):
    p = build(TestClientServiceClient(service), repo, policy=Policy(), reasoner=RuleReasoner(),
              thresholds=Thresholds(min_requests=5, cooldown_s=0), metrics=source(prom))
    for a in p.agents:
        if a.name == "rollback":
            a.settle_s = 0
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
