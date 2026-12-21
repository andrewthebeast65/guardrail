"""Learned baselines: the EWMA detector on its own, the monitor using it, and the pipeline."""
import asyncio
import random

import pytest
from pydantic import ValidationError

from remediator.agents.monitor import Thresholds
from remediator.baseline import BaselineConfig, BaselineDetector, Ewma
from remediator.orchestrator import build
from remediator.policy import Policy
from remediator.reasoner import RuleReasoner
from remediator.service_client import TestClientServiceClient

# --- the detector ------------------------------------------------------------------------------


def test_ewma_matches_closed_form():
    e = Ewma(alpha=0.5)
    for x in (10.0, 20.0, 20.0):
        e.update(x)
    # mean: 10 -> 15 -> 17.5; var: 0 -> 0.5*(0+10*5)=25 -> 0.5*(25+5*2.5)=18.75
    assert e.mean == pytest.approx(17.5)
    assert e.var == pytest.approx(18.75)
    assert e.n == 3


def test_half_life_sets_alpha():
    cfg = BaselineConfig(half_life=10)
    assert (1 - cfg.alpha) ** 10 == pytest.approx(0.5)


def test_not_ready_until_warmed_up():
    d = BaselineDetector(BaselineConfig(warmup=5))
    for _ in range(4):
        v = d.observe("p95_ms", 40.0)
        assert not v.ready and not v.anomalous
    assert d.judge("p95_ms", 10_000.0).ready is False
    d.observe("p95_ms", 40.0)
    v = d.judge("p95_ms", 10_000.0)
    assert v.ready and v.anomalous and v.samples == 5


def test_step_above_noisy_baseline_is_anomalous_but_noise_is_not():
    rng = random.Random(7)
    d = BaselineDetector()
    for _ in range(60):
        assert not d.observe("p95_ms", rng.gauss(40, 5)).anomalous
    v = d.judge("p95_ms", 200.0)
    assert v.anomalous and v.baseline == pytest.approx(40, abs=5)
    assert v.threshold < 200 < 500  # caught well below the static ceiling
    assert not d.judge("p95_ms", 70.0).anomalous


def test_floors_keep_a_flat_signal_from_firing_on_jitter():
    d = BaselineDetector(BaselineConfig(warmup=3))
    for _ in range(10):
        d.observe("p95_ms", 40.0)
        d.observe("error_rate", 0.0)
    p95 = d.judge("p95_ms", 90.0)
    assert p95.spread == 25.0 and not p95.anomalous           # 40 + 4 * 25 = 140
    assert d.judge("p95_ms", 141.0).anomalous
    assert not d.judge("error_rate", 0.03).anomalous           # 0 + 4 * 0.01
    assert d.judge("error_rate", 0.05).anomalous
    # the relative floor takes over on slow services: 1000 ms baseline, 15% -> 150 ms spread
    slow = BaselineDetector(BaselineConfig(warmup=3))
    for _ in range(5):
        slow.observe("p95_ms", 1000.0)
    assert slow.judge("p95_ms", 1000.0).spread == pytest.approx(150.0)
    assert not slow.judge("p95_ms", 1500.0).anomalous
    assert slow.judge("p95_ms", 1700.0).anomalous


def test_anomalous_samples_are_not_learned():
    d = BaselineDetector(BaselineConfig(warmup=3))
    for _ in range(5):
        d.observe("p95_ms", 40.0)
    for _ in range(50):  # a long incident does not drag the baseline up
        assert d.observe("p95_ms", 900.0).anomalous
    assert d.judge("p95_ms", 900.0).baseline == pytest.approx(40.0)


def test_seasonal_buckets_compare_like_with_like():
    now = [0.0]
    cfg = BaselineConfig(warmup=3, season_s=86400, buckets=24)
    d = BaselineDetector(cfg, clock=lambda: now[0])
    night, day = 2 * 3600 + 60, 14 * 3600 + 60
    for n in range(10):  # nightly batch: always slow at 02:00, fast in the afternoon
        d.observe("p95_ms", 800.0, at=n * 86400 + night)
        d.observe("p95_ms", 40.0, at=n * 86400 + day)
    v_night = d.judge("p95_ms", 800.0, at=11 * 86400 + night)
    assert v_night.seasonal and not v_night.anomalous
    v_day = d.judge("p95_ms", 800.0, at=11 * 86400 + day)
    assert v_day.seasonal and v_day.anomalous
    # a bucket with no history yet falls back to the overall baseline
    v_new = d.judge("p95_ms", 800.0, at=11 * 86400 + 9 * 3600)
    assert v_new.ready and not v_new.seasonal
    # the clock is used when no time is given
    now[0] = 11 * 86400 + night
    assert d.bucket() == 2 and d.judge("p95_ms", 800.0).seasonal


def test_disabled_detector_never_judges():
    d = BaselineDetector(BaselineConfig(enabled=False, warmup=1))
    for _ in range(5):
        d.observe("p95_ms", 40.0)
    assert not d.judge("p95_ms", 10_000.0).ready


def test_config_validation():
    with pytest.raises(ValidationError):
        BaselineConfig(season_s=86400, buckets=1)
    with pytest.raises(ValidationError):
        BaselineConfig(k=0)
    with pytest.raises(KeyError):
        BaselineDetector().judge("cpu", 1.0)


# --- the monitor ---------------------------------------------------------------------------------


class Scripted:
    """A metrics source that returns whatever snapshot the test sets."""

    name = "scripted"

    def __init__(self):
        self.snap = {}

    def set(self, **kw):
        self.snap = {"requests": 100, "errors": 0, "error_rate": 0.0, "p95_ms": 40.0, "window_s": 30.0,
                     "by_path": {}, "version": "1.4.0", "previous_version": None, "deployed_at": 0.0,
                     "healthy": True, **kw}

    def snapshot(self):
        return dict(self.snap)


def monitor(repo, service, **baseline):
    src = Scripted()
    cfg = BaselineConfig(**{"warmup": 5, **baseline})
    p = build(TestClientServiceClient(service), repo, policy=Policy(), reasoner=RuleReasoner(),
              thresholds=Thresholds(min_requests=5, cooldown_s=0, baseline=cfg), metrics=src)
    return p, src


def warm(p, src, n=5, **kw):
    for _ in range(n):
        src.set(**kw)
        assert p.monitor.assess(src.snapshot()) == {}


def test_monitor_fires_on_baseline_below_the_ceiling(repo, service):
    p, src = monitor(repo, service)
    warm(p, src, p95_ms=40.0)
    src.set(p95_ms=200.0)  # under the 500 ms ceiling, five times the norm
    found = p.monitor.assess(src.snapshot())
    det = found["latency_spike"]
    assert det["reasons"] == ["baseline"] and det["baseline"]["baseline"] == pytest.approx(40.0)
    assert det["ceiling"] == 500.0


def test_ceilings_apply_while_warming_up_and_without_baselines(repo, service):
    p, src = monitor(repo, service)
    src.set(p95_ms=600.0)
    det = p.monitor.assess(src.snapshot())["latency_spike"]
    assert det["reasons"] == ["ceiling"] and det["baseline"]["ready"] is False
    p, src = monitor(repo, service, enabled=False)
    warm(p, src, p95_ms=40.0)
    src.set(p95_ms=200.0)
    assert p.monitor.assess(src.snapshot()) == {}
    src.set(error_rate=0.2)
    assert p.monitor.assess(src.snapshot())["error_spike"]["reasons"] == ["ceiling"]


def test_service_bad_from_the_start_still_fires(repo, service):
    """A baseline would learn a constant 20% error rate as normal; the ceiling does not."""
    p, src = monitor(repo, service)
    for _ in range(20):
        src.set(error_rate=0.2)
        assert "error_spike" in p.monitor.assess(src.snapshot())
    assert p.monitor.baseline.judge("error_rate", 0.2).ready is False  # never learned


def test_monitor_does_not_learn_untrusted_or_anomalous_snapshots(repo, service):
    p, src = monitor(repo, service)
    for kw in ({"requests": 2, "p95_ms": 900.0}, {"healthy": False, "p95_ms": 900.0}):
        for _ in range(10):
            src.set(**kw)
            p.monitor.assess(src.snapshot())
    assert p.monitor.baseline.judge("p95_ms", 40.0).samples == 0
    warm(p, src, p95_ms=40.0)
    for _ in range(20):  # a sustained error spike teaches neither signal
        src.set(error_rate=0.3, p95_ms=45.0)
        assert list(p.monitor.assess(src.snapshot())) == ["error_spike"]
    assert p.monitor.baseline.judge("p95_ms", 40.0).samples == 5


def test_baseline_error_spike_after_deploy_is_a_deploy_regression(repo, service):
    import time
    p, src = monitor(repo, service)
    warm(p, src, error_rate=0.0)
    src.set(error_rate=0.045, version="1.5.0", previous_version="1.4.0", deployed_at=time.time())
    det = p.monitor.assess(src.snapshot())["deploy_regression"]
    assert det["reasons"] == ["baseline"] and det["signal"] == "error_rate"


def test_unhealthy_target_fires_with_its_reason(repo, service):
    p, src = monitor(repo, service)
    src.set(requests=0, healthy=False)
    assert p.monitor.assess(src.snapshot())["error_spike"]["reasons"] == ["unhealthy"]


# --- the pipeline, on the real service -----------------------------------------------------------


def test_slowdown_under_the_ceiling_is_detected_and_escalated_with_its_baseline(repo, service):
    def send(n):
        for _ in range(n):
            service.post("/checkout", json={"items": [{"sku": "a", "price_cents": 100, "qty": 1}]})

    async def run():
        p = build(TestClientServiceClient(service), repo, policy=Policy(), reasoner=RuleReasoner(),
                  thresholds=Thresholds(min_requests=5, cooldown_s=0, p95_ms=2000,
                                        baseline=BaselineConfig(warmup=5)))
        await p.start(poll=False)
        send(6)
        for _ in range(5):  # healthy polls teach the baseline
            assert await p.monitor.check_once() == []
        service.post("/internal/faults", json={"inventory_latency_ms": 150})
        send(8)
        assert await p.monitor.check_once() == ["latency_spike"]
        await p.ctx.bus.drain()
        await p.stop()
        return p

    p = asyncio.run(run())
    [inc] = p.ctx.incidents.all()
    assert inc.kind == "latency_spike" and inc.state == "escalated"
    det = inc.context["detection"]
    assert det["reasons"] == ["baseline"] and det["value"] < 2000
    assert "(baseline" in inc.context["diagnosis"]["summary"]
