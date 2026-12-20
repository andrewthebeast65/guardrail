"""The /metrics endpoint: Prometheus text exposition format, cumulative counters and histogram."""
import re

import pytest
from fastapi.testclient import TestClient

from app import state
from app.main import app
from app.telemetry import BUCKETS_S, TELEMETRY

SAMPLE = re.compile(r"^([a-zA-Z_:][a-zA-Z0-9_:]*)(\{.*\})?\s+(\S+)$")
LABEL = re.compile(r'([a-zA-Z_][a-zA-Z0-9_]*)="((?:[^"\\]|\\.)*)"')


def parse(text):
    """Minimal exposition parser: [(name, labels, value)], plus {name: type} from # TYPE lines."""
    samples, types = [], {}
    for line in text.splitlines():
        if line.startswith("# TYPE "):
            _, _, name, kind = line.split()
            types[name] = kind
            continue
        if not line or line.startswith("#"):
            continue
        m = SAMPLE.match(line)
        assert m, f"not a valid sample line: {line!r}"
        labels = dict(LABEL.findall(m.group(2) or ""))
        samples.append((m.group(1), labels, float(m.group(3))))
    return samples, types


def value(samples, name, **labels):
    hits = [v for n, l, v in samples if n == name and all(l.get(k) == w for k, w in labels.items())]
    assert len(hits) == 1, f"{name}{labels}: {hits}"
    return hits[0]


@pytest.fixture
def client():
    saved = dict(state.DEPLOY), dict(state.FAULTS), set(state.KNOWN_GOOD)
    state.DEPLOY.update(version="1.4.0", previous_version=None, bad_release=False, deployed_at=1000.0)
    state.FAULTS.update(inventory_latency_ms=0)
    TELEMETRY.reset()
    yield TestClient(app, raise_server_exceptions=False)
    state.DEPLOY.update(saved[0])
    state.FAULTS.update(saved[1])
    state.KNOWN_GOOD.clear()
    state.KNOWN_GOOD.update(saved[2])
    TELEMETRY.reset()


def checkout(client, qty=1):
    return client.post("/checkout", json={"items": [{"sku": "a", "price_cents": 100, "qty": qty}]})


def test_exposition_format_and_counters(client):
    for _ in range(3):
        checkout(client)
    checkout(client, qty=0)  # invalid input -> 422
    client.get("/health")
    resp = client.get("/metrics")
    assert resp.status_code == 200
    assert resp.headers["content-type"].startswith("text/plain; version=0.0.4")
    samples, types = parse(resp.text)
    assert types == {"http_requests_total": "counter", "http_request_duration_seconds": "histogram",
                     "app_build_info": "gauge", "app_deployed_at_seconds": "gauge", "app_healthy": "gauge"}
    assert value(samples, "http_requests_total", method="POST", path="/checkout", code="200") == 3
    assert value(samples, "http_requests_total", method="POST", path="/checkout", code="422") == 1
    assert value(samples, "http_requests_total", method="GET", path="/health", code="200") == 1
    assert value(samples, "app_build_info", version="1.4.0") == 1
    assert value(samples, "app_deployed_at_seconds") == 1000.0
    assert value(samples, "app_healthy") == 1


def test_histogram_is_cumulative_and_consistent(client):
    state.FAULTS.update(inventory_latency_ms=30)
    for _ in range(4):
        checkout(client)
    samples, _ = parse(client.get("/metrics").text)
    buckets = [(l["le"], v) for n, l, v in samples
               if n == "http_request_duration_seconds_bucket" and l["path"] == "/checkout"]
    assert [le for le, _ in buckets] == [*(format(b, "g") for b in BUCKETS_S), "+Inf"]
    counts = [v for _, v in buckets]
    assert counts == sorted(counts), "bucket counts must be cumulative"
    count = value(samples, "http_request_duration_seconds_count", path="/checkout")
    assert counts[-1] == count == 4
    assert value(samples, "http_request_duration_seconds_bucket", path="/checkout", le="0.025") == 0
    assert value(samples, "http_request_duration_seconds_sum", path="/checkout") >= 4 * 0.030


def test_scrape_and_control_traffic_is_not_metered(client):
    client.get("/metrics")
    client.get("/internal/metrics")
    client.post("/internal/faults", json={"inventory_latency_ms": 0})
    samples, _ = parse(client.get("/metrics").text)
    requests = [s for s in samples if s[0] == "http_requests_total"]
    assert requests and all(v == 0 for _, _, v in requests)
    assert not [s for s in requests if s[1]["path"].startswith(("/internal", "/metrics"))]


def test_declared_routes_are_exported_at_zero_before_traffic(client):
    """increase() needs a zero sample before the first burst, or the burst reads as no change."""
    samples, _ = parse(client.get("/metrics").text)
    for code in ("200", "422", "500"):
        assert value(samples, "http_requests_total", method="POST", path="/checkout", code=code) == 0
    assert value(samples, "http_requests_total", method="GET", path="/health", code="503") == 0
    assert value(samples, "http_request_duration_seconds_count", path="/checkout") == 0
    assert value(samples, "http_request_duration_seconds_bucket", path="/checkout", le="+Inf") == 0


def test_unmatched_routes_share_one_label(client):
    for path in ("/a", "/b/c", "/wp-login.php"):
        client.get(path)
    samples, _ = parse(client.get("/metrics").text)
    assert value(samples, "http_requests_total", path="<unmatched>", code="404") == 3


def test_deploy_resets_counters_and_reports_release(client):
    checkout(client)
    client.post("/internal/deploy", json={"version": "1.5.0", "bad": True})
    samples, _ = parse(client.get("/metrics").text)
    # counters restart from zero, but the declared series stay exported for increase()
    assert value(samples, "http_requests_total", path="/checkout", code="200") == 0
    assert value(samples, "http_requests_total", path="/checkout", code="500") == 0
    assert checkout(client).status_code == 500  # the bad release fails every checkout
    samples, _ = parse(client.get("/metrics").text)
    assert value(samples, "http_requests_total", path="/checkout", code="500") == 1
    assert value(samples, "app_build_info", version="1.5.0", previous_version="1.4.0") == 1
    assert value(samples, "app_healthy") == 0
    assert value(samples, "app_deployed_at_seconds") > 1000.0


def test_request_series_carry_the_running_release(client):
    """The version label lets PromQL scope traffic to the running release: after a rollback,
    the bad release's 5xx stay on its own series."""
    checkout(client)
    samples, _ = parse(client.get("/metrics").text)
    request_series = [l for n, l, _ in samples if n.startswith("http_")]
    assert request_series and all(l["version"] == "1.4.0" for l in request_series)
    client.post("/internal/deploy", json={"version": "1.5.0", "bad": True})
    checkout(client)
    samples, _ = parse(client.get("/metrics").text)
    assert value(samples, "http_requests_total", version="1.5.0", path="/checkout", code="500") == 1
    assert value(samples, "http_request_duration_seconds_count", version="1.5.0", path="/checkout") == 1
    assert not [l for n, l, _ in samples if n.startswith("http_") and l["version"] != "1.5.0"]


def test_internal_window_reports_per_route_p95(client):
    state.FAULTS.update(inventory_latency_ms=40)
    for _ in range(3):
        checkout(client)
    client.get("/health")
    by_path = client.get("/internal/metrics").json()["by_path"]
    assert by_path["/checkout"]["requests"] == 3 and by_path["/checkout"]["p95_ms"] >= 40
    assert by_path["/health"]["p95_ms"] < by_path["/checkout"]["p95_ms"]


def test_label_values_are_escaped(client):
    state.DEPLOY.update(version='1.4.0-"rc"\\x\n')
    samples, _ = parse(client.get("/metrics").text)
    [(_, labels, _)] = [s for s in samples if s[0] == "app_build_info"]
    assert labels["version"] == '1.4.0-\\"rc\\"\\\\x\\n'
