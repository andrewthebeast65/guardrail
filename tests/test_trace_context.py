"""Following a failed or slow call from one service into another, and checking `depends_on` against traces."""
import logging
import time

import pytest
from fastapi.testclient import TestClient

from remediator.agents import monitor as monitor_module
from remediator.api import create_app
from remediator.dependencies import ObservedCalls
from remediator.tracing import calls_to, follow

from .test_correlation import Rig


def call(span_id, ms=10.0, start=0.0, error=False, service="checkout"):
    return {"id": span_id, "parent": None, "name": "call", "start_ms": start, "duration_ms": ms, "error": error,
            "attributes": {"peer.service": service} if service else {}}


def request(trace_id, span_id, spans=(), parent_id=None, path="/orders", status=200, ms=20.0, ts=1.0):
    return {"trace_id": trace_id, "span_id": span_id, "parent_id": parent_id, "method": "POST", "path": path,
            "status": status, "ts": ts, "duration_ms": ms, "request": None, "spans": list(spans)}


def error(trace_id, span_id, dependency=None, message="boom"):
    return {"ts": 0, "type": "RuntimeError", "message": message, "trace_id": trace_id, "span_id": span_id,
            "request": {"method": "POST", "path": "/orders", "json": {}},
            "frames": [{"file": "app/x.py", "line": 7, "func": "x", "code": "x()"}],
            **({"dependency": {"service": dependency, "failure": "http_5xx"}} if dependency else {})}


# -- joining the two halves ---------------------------------------------------------------------

def test_picks_the_call_that_failed_or_the_slowest_one():
    t = request("t1", "r1", [call("a", ms=90), call("b", start=1, error=True), call("c", start=2, error=True),
                             call("d", ms=500, error=True, start=3, service="payments")])
    other = request("t2", "r2", [call("e", service=None)])
    assert [c["span_id"] for c in calls_to("checkout", [t, other], failed=True)] == ["c"]
    assert [c["span_id"] for c in calls_to("checkout", [t, other], failed=False)] == ["a"]


def test_follow_names_the_request_and_its_error():
    calls = calls_to("checkout", [request("t1", "r1", [call("a", ms=12, error=True)])], failed=True)
    [r] = follow("checkout", calls, [request("t1", "s1", parent_id="a", path="/checkout", status=500, ms=3)],
                 [error("t1", "s1", message="x" * 999)])
    assert r["request"]["error"] == {"type": "RuntimeError", "message": "x" * 200, "file": "app/x.py", "line": 7}
    assert r["summary"].startswith("/orders waited 12 ms for checkout POST /checkout, which answered 500 in 3 ms "
                                   "(RuntimeError: xxx") and r["summary"].endswith("at app/x.py:7)")


def test_a_trace_id_shared_by_a_client_does_not_mix_up_requests():
    calls = calls_to("checkout", [request("t1", "r1", [call("a", error=True)])], failed=True)
    others = [request("t1", "s2", parent_id="zz", status=500), request("t1", "s3", status=500)]
    [r] = follow("checkout", calls, others, [error("t1", "s2")])
    assert r["request"] is None and "no finished request in checkout's traces" in r["summary"]
    [r] = follow("checkout", calls, [*others, request("t1", "s1", parent_id="a", status=503)], [error("t1", "s2")])
    assert r["request"]["status"] == 503 and "error" not in r["request"]


# -- on the incident ----------------------------------------------------------------------------

def failing_orders(rig, n=5):
    """`n` orders that failed because checkout answered 500, as both services recorded them."""
    rig.checkout.failing()
    rig.storefront.failing("checkout")
    rig.storefront.traces = [request(f"t{k}", f"r{k}", [call(f"c{k}", error=True)], status=502) for k in range(n)]
    rig.storefront.errors = [error(f"t{k}", f"r{k}", "checkout", "checkout: answered HTTP 500") for k in range(n)]
    rig.checkout.traces = [request(f"t{k}", f"s{k}", parent_id=f"c{k}", path="/checkout", status=500) for k in range(n)]
    rig.checkout.errors = [error(f"t{k}", f"s{k}", message="no gateway") for k in range(n)]


def test_linked_incident_names_the_failed_requests(repo, tmp_path):
    rig = Rig(repo, tmp_path)

    async def scenario():
        failing_orders(rig)
        await rig.poll()
        await rig.settle()
        front = rig.incident("storefront")
        followed = front.context["correlation"]["requests"]
        assert [r["request"]["span_id"] for r in followed] == ["s4", "s3", "s2"]  # newest first
        [link] = [t for t in front.timeline if t["what"] == "correlating -> linked"]
        assert "RuntimeError: no gateway" in link["request"]
    rig.run(scenario)


def test_slow_call_is_followed_and_reaches_the_diagnosis(repo, tmp_path):
    rig = Rig(repo, tmp_path)

    async def scenario():
        rig.storefront.slow()
        rig.storefront.traces = [{**request("t1", "r1", [call("a", ms=1900)], ms=2000), "path": None}]
        rig.checkout.traces = [request("t1", "s1", parent_id="a", path="/checkout", ms=4)]
        await rig.poll("storefront")
        await rig.tick(16)  # checkout has no incident, so the storefront is diagnosed by itself
        dx = rig.incident("storefront").context["diagnosis"]
        # 1900 ms of waiting for 4 ms of work: the time is lost between the two, not inside checkout.
        assert "waited 1900 ms for checkout POST /checkout, which answered 200 in 4 ms" in dx["root_cause"]
    rig.run(scenario)


@pytest.mark.parametrize("fault", ["hangs", "down"])
def test_a_dependency_that_cannot_be_read_does_not_hold_up_the_anomaly(repo, tmp_path, monkeypatch, fault):
    rig = Rig(repo, tmp_path)
    monkeypatch.setattr(monitor_module, "FOLLOW_TIMEOUT_S", 0.05)

    def get(path):
        if fault == "down":
            raise ConnectionRefusedError
        time.sleep(0.5)

    async def scenario():
        failing_orders(rig)
        rig.checkout.get = get
        start = time.monotonic()
        await rig.p.monitors["storefront"].check_once()
        assert time.monotonic() - start < 0.4
        await rig.p.ctx.bus.drain()
        front = rig.incident("storefront")
        assert front.state == "correlating" and front.context["correlation"]["requests"] == []
    rig.run(scenario)


# -- depends_on ---------------------------------------------------------------------------------

def test_undeclared_dependency_is_reported_but_not_trusted(repo, tmp_path, caplog):
    rig = Rig(repo, tmp_path, depends_on=())

    async def scenario():
        failing_orders(rig)
        with caplog.at_level(logging.WARNING):
            await rig.poll("storefront")
            await rig.p.monitors["storefront"]._check_dependencies()
        front = rig.incident("storefront")
        assert "correlation" not in front.context and front.state == "escalated"
        [note] = [t for t in front.timeline if "missing from depends_on" in t["what"]]
        assert note["dependency"] == "checkout" and "no gateway" in note["request"]
    rig.run(scenario)
    assert len([r for r in caplog.records if "missing from its depends_on" in r.message]) == 1
    rows = {r["service"]: r for r in
            TestClient(create_app(rig.p), base_url="http://localhost").get("/dependencies").json()}
    assert rows["storefront"]["undeclared"] == ["checkout"] and rows["storefront"]["traced_requests"] == 5
    assert rows["checkout"]["calls"] == []


def test_observed_calls_count_each_request_once_and_list_what_was_never_seen():
    seen = ObservedCalls()
    first = [request("t1", "r1", [call("a")], ts=1.0), request("t2", "r2", ts=2.0)]
    assert seen.record("storefront", first) == {"checkout"}
    assert seen.since("storefront") == 2.0
    later = request("t3", "r3", [call("b"), call("c", service="stripe"), call("d", service="storefront")], ts=3.0)
    assert seen.record("storefront", [*first, later]) == {"stripe"}
    report = seen.report("storefront", {"checkout", "search"}, {"checkout", "search"}.__contains__)
    assert report["traced_requests"] == 3 and report["not_seen"] == ["search"]
    # Not monitored, so declaring it would change nothing: listed, but not as a mistake.
    assert report["undeclared"] == [] and report["calls"][1] == {
        "service": "stripe", "last_seen_at": 3.0, "declared": False, "monitored": False}
