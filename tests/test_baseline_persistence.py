"""Per-route baselines, and learned baselines that survive a restart."""
import asyncio
import json
import shutil
import subprocess
import time

import pytest

from remediator.agents.monitor import Thresholds
from remediator.baseline import BaselineConfig, ServiceBaselines
from remediator.orchestrator import build
from remediator.policy import Policy
from remediator.reasoner import RuleReasoner
from remediator.service_client import TestClientServiceClient
from remediator.state import BASELINES, MemoryStateBackend, RedisStateBackend, StateBackend

QUIET = {"p95_ms": 40.0, "error_rate": 0.0}


def route(p95=40.0, requests=100, errors=0):
    return {"requests": requests, "errors": errors, "p95_ms": p95}


def baselines(backend=None, now=None, name="checkout", **cfg):
    now = now if now is not None else [1000.0]
    return ServiceBaselines(name, BaselineConfig(**{"warmup": 3, "save_interval_s": 0, **cfg}), backend,
                            clock=lambda: now[0])


def teach(b, by_path, n=5, at=1000.0):
    for _ in range(n):
        b.learn(QUIET, by_path, at)


# --- per-route baselines -------------------------------------------------------------------------


def test_routes_are_compared_with_their_own_normal():
    b = baselines()
    normal = {"/checkout": route(40), "/export": route(1500)}
    teach(b, normal)
    assert b.judge_routes(normal, 1000.0) == {}
    [hit] = b.judge_routes({"/checkout": route(300), "/export": route(1500)}, 1000.0)["p95_ms"]
    assert hit["path"] == "/checkout" and hit["baseline"] == pytest.approx(40)
    # worst first means furthest above its own baseline, not slowest in absolute terms
    hits = b.judge_routes({"/export": route(2500), "/checkout": route(600)}, 1000.0)["p95_ms"]
    assert [h["path"] for h in hits] == ["/checkout", "/export"]


def test_quiet_routes_are_neither_judged_nor_learned():
    b = baselines(route_min_requests=30)
    teach(b, {"/checkout": route(40), "/rare": route(40, requests=29)})
    assert list(b.routes) == ["/checkout"]
    assert b.judge_routes({"/checkout": route(5000, requests=29)}, 1000.0) == {}


def test_a_stray_error_does_not_fire_a_route():
    b = baselines(route_min_errors=3)
    teach(b, {"/a": route(requests=40)})
    assert b.judge_routes({"/a": route(requests=40, errors=2)}, 1000.0) == {}  # 5%, but two errors
    # and that high rate is not learned as normal either
    b.learn(QUIET, {"/a": route(requests=40, errors=2)}, 1000.0)
    assert b.routes["/a"].judge("error_rate", 0.0).baseline == 0.0
    [hit] = b.judge_routes({"/a": route(requests=40, errors=3)}, 1000.0)["error_rate"]
    assert hit["value"] == pytest.approx(0.075)


def test_routes_without_latency_are_judged_on_errors_only():
    b = baselines()
    for stats in ({"requests": 100, "errors": 0}, route(p95=0.0)):
        teach(b, {"/a": stats})
        assert b.routes["/a"].judge("p95_ms", 9999.0).samples == 0
    assert "error_rate" in b.judge_routes({"/a": {"requests": 100, "errors": 50}}, 1000.0)


def test_route_count_is_bounded_and_drops_the_least_recently_learned():
    b = baselines(max_routes=2)
    for path in ("/a", "/b", "/a", "/c"):
        b.learn(QUIET, {path: route()}, 1000.0)
    assert list(b.routes) == ["/a", "/c"]


def test_routes_can_be_turned_off():
    b = baselines(routes=False)
    teach(b, {"/a": route()})
    assert not b.routes and b.judge_routes({"/a": route(9999)}, 1000.0) == {}
    assert b.service.judge("p95_ms", 40.0).ready


# --- persistence ---------------------------------------------------------------------------------


def check_roundtrip(backend):
    now = [2 * 3600.0]
    cfg = dict(season_s=86400, buckets=24)
    first = baselines(backend, now, **cfg)
    for x in (38.0, 40.0, 45.0, 41.0):
        first.learn({"p95_ms": x, "error_rate": 0.01}, {"/a": route(x), "/b": route(2 * x)}, now[0])
    second = baselines(backend, now, **cfg)
    assert list(second.routes) == ["/a", "/b"]
    for signal in ("p95_ms", "error_rate"):
        v = second.service.judge(signal, 500.0)
        assert v == first.service.judge(signal, 500.0) and v.ready and v.seasonal and v.samples == 4
    assert second.routes["/b"].judge("p95_ms", 500.0) == first.routes["/b"].judge("p95_ms", 500.0)
    # both keep learning identically from there
    for b in (first, second):
        b.service.learn("p95_ms", 60.0, now[0])
    assert second.service.judge("p95_ms", 60.0) == first.service.judge("p95_ms", 60.0)


def test_baselines_survive_restart():
    check_roundtrip(MemoryStateBackend())


def test_services_do_not_share_baselines():
    backend = MemoryStateBackend()
    teach(baselines(backend, name="checkout"), {})
    assert baselines(backend, name="billing").service.judge("p95_ms", 40.0).samples == 0


def test_stale_baselines_are_not_restored():
    backend, now = MemoryStateBackend(), [1000.0]
    teach(baselines(backend, now, max_age_s=600), {"/a": route()})
    now[0] = 1600.0
    assert baselines(backend, now, max_age_s=600).service.judge("p95_ms", 40.0).ready
    now[0] = 1601.0
    old = baselines(backend, now, max_age_s=600)
    assert not old.service.judge("p95_ms", 40.0).ready and not old.routes


def test_changed_season_layout_keeps_only_the_overall_baseline():
    backend = MemoryStateBackend()
    teach(baselines(backend, season_s=86400, buckets=24), {})
    v = baselines(backend, season_s=86400, buckets=12).service.judge("p95_ms", 40.0)
    assert v.ready and not v.seasonal


@pytest.mark.parametrize("damage", [
    lambda d: "not json",
    lambda d: json.dumps({**d, "format": 2}),
    lambda d: json.dumps({**d, "service": {"overall": {"p95_ms": {"mean": 40, "var": -1, "n": 5}}}}),
])
def test_unreadable_document_means_a_cold_start(damage):
    backend = MemoryStateBackend()
    teach(baselines(backend), {})
    backend.put(BASELINES, "checkout", damage(json.loads(backend.load(BASELINES)["checkout"])))
    b = baselines(backend)
    assert not b.service.judge("p95_ms", 40.0).ready
    teach(b, {})  # and the next save replaces it
    assert baselines(backend).service.judge("p95_ms", 40.0).ready


class Flaky(StateBackend):
    def __init__(self):
        self.down, self.puts, self.docs = False, 0, {}

    def put(self, kind, key, doc):
        self.puts += 1
        if self.down:
            raise ConnectionError("backend down")
        self.docs[key] = doc

    def load(self, kind):
        if self.down:
            raise ConnectionError("backend down")
        return dict(self.docs)


def test_saves_are_throttled_and_flushed():
    backend = Flaky()
    b = baselines(backend, save_interval_s=10)
    for t in range(1000, 1010):
        b.learn(QUIET, {}, float(t))
    assert backend.puts == 1
    b.learn(QUIET, {}, 1010.0)
    assert backend.puts == 2
    b.learn(QUIET, {}, 1011.0)
    b.save()
    b.save()  # nothing new: no write
    assert backend.puts == 3
    assert baselines(backend).service.judge("p95_ms", 40.0).samples == 12


def test_backend_outage_does_not_stop_learning():
    backend = Flaky()
    backend.down = True
    b = baselines(backend, save_interval_s=10)  # the failed load is a cold start
    for t in range(1000, 1010):
        b.learn(QUIET, {}, float(t))
    assert backend.puts == 1  # throttled while failing, too
    assert b.service.judge("p95_ms", 40.0).samples == 10
    backend.down = False
    b.save()
    assert baselines(backend).service.judge("p95_ms", 40.0).samples == 10


def test_disabled_baselines_touch_no_storage():
    backend = Flaky()
    teach(baselines(backend, enabled=False), {"/a": route()})
    assert backend.puts == 0


# --- the monitor and the pipeline ----------------------------------------------------------------


class Scripted:
    name = "scripted"

    def __init__(self):
        self.set()

    def set(self, by_path=None, **kw):
        self.snap = {"requests": 1000, "errors": 0, "error_rate": 0.0, "p95_ms": 40.0, "window_s": 30.0,
                     "by_path": by_path or {}, "version": "1.4.0", "previous_version": None,
                     "deployed_at": 0.0, "healthy": True, **kw}

    def snapshot(self):
        return dict(self.snap)


def platform(repo, service, metrics=None, state=None, **thresholds):
    t = Thresholds(**{"min_requests": 5, "cooldown_s": 0, "baseline": BaselineConfig(warmup=5), **thresholds})
    return build(TestClientServiceClient(service), repo, policy=Policy(), reasoner=RuleReasoner(),
                 thresholds=t, metrics=metrics, state=state)


def test_route_regression_hidden_in_the_service_numbers_is_diagnosed(repo, service):
    src = Scripted()
    p = platform(repo, service, src)

    async def run():
        await p.start(poll=False)
        src.set({"/checkout": route(40), "/export": route(1500)})
        for _ in range(5):
            assert await p.monitor.check_once() == []
        src.set({"/checkout": route(400), "/export": route(1500)})  # service-wide p95 has not moved
        assert await p.monitor.check_once() == ["latency_spike"]
        await p.ctx.bus.drain()
        await p.stop()

    asyncio.run(run())
    [inc] = p.ctx.incidents.all()
    det = inc.context["detection"]
    assert det["reasons"] == ["route_baseline"] and [r["path"] for r in det["routes"]] == ["/checkout"]
    # names the route that regressed, not the one that is always slowest
    assert "worst on /checkout (p95 400 ms, baseline 40 ms)" in inc.context["diagnosis"]["summary"]
    # the incident taught neither the route nor the service
    assert p.monitor.baselines.routes["/checkout"].judge("p95_ms", 40.0).samples == 5
    assert p.monitor.baseline.judge("p95_ms", 40.0).samples == 5


def test_route_errors_after_a_deploy_are_a_deploy_regression(repo, service):
    src = Scripted()
    p = platform(repo, service, src)
    for _ in range(5):
        src.set({"/checkout": route()})
        assert p.monitor.assess(src.snapshot()) == {}
    src.set({"/checkout": route(errors=10)}, errors=10, error_rate=0.01, version="1.5.0",
            previous_version="1.4.0", deployed_at=time.time())
    det = p.monitor.assess(src.snapshot())["deploy_regression"]
    assert det["reasons"] == ["route_baseline"] and det["signal"] == "error_rate"


def check_restarted_monitor_is_warm(repo, service, backend):
    """The first poll after a restart catches a slowdown that is under the static ceiling."""

    def send(n):
        for _ in range(n):
            service.post("/checkout", json={"items": [{"sku": "a", "price_cents": 100, "qty": 1}]})

    async def run():
        first = platform(repo, service, state=backend, p95_ms=5000)
        await first.start(poll=False)
        send(35)
        for _ in range(5):
            assert await first.monitor.check_once() == []
        await first.stop()  # flushes what the save interval still held back

        second = platform(repo, service, state=backend, p95_ms=5000)
        await second.start(poll=False)
        service.post("/internal/faults", json={"inventory_latency_ms": 200})
        send(8)
        assert await second.monitor.check_once() == ["latency_spike"]
        await second.ctx.bus.drain()
        await second.stop()
        return second

    [inc] = asyncio.run(run()).ctx.incidents.all()
    det = inc.context["detection"]
    assert det["reasons"] == ["baseline", "route_baseline"] and det["baseline"]["samples"] == 5
    assert det["routes"][0]["path"] == "/checkout"


def test_restarted_monitor_is_warm(repo, service):
    check_restarted_monitor_is_warm(repo, service, MemoryStateBackend())


def test_redis_baselines(tmp_path, repo, service):
    if not shutil.which("redis-server"):
        pytest.skip("redis-server not installed")
    proc = subprocess.Popen(["redis-server", "--port", "6393", "--save", "", "--appendonly", "no",
                             "--dir", str(tmp_path)], stdout=subprocess.DEVNULL)
    try:
        time.sleep(0.5)
        url = "redis://127.0.0.1:6393/0"
        check_roundtrip(RedisStateBackend(url, prefix="roundtrip"))
        check_restarted_monitor_is_warm(repo, service, RedisStateBackend(url, prefix="restart"))
    finally:
        proc.terminate()
        proc.wait()
