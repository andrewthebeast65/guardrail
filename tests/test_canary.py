"""Canary analysis: a rollback counts as a success only once the restored release has proved itself."""
import asyncio

import pytest
from pydantic import ValidationError

from remediator.agents.canary import new_canary
from remediator.agents.monitor import Thresholds
from remediator.baseline import BaselineConfig
from remediator.events import Diagnosis, Event, Topics
from remediator.incidents import Incident
from remediator.metrics import MetricsUnavailable
from remediator.orchestrator import build
from remediator.policy import CanaryPolicy, Policy
from remediator.reasoner import RuleReasoner
from remediator.service_client import TestClientServiceClient
from remediator.state import MemoryStateBackend

T0 = 1_000_000.0


class Metrics:
    """A metrics source whose next snapshot (or exception) the test sets."""
    name = "fake"

    def __init__(self):
        self.next = None

    def snapshot(self):
        if isinstance(self.next, Exception):
            raise self.next
        return self.next


def snap(version="1.4.0", requests=50, error_rate=0.0, p95_ms=20.0, healthy=True, **extra):
    return {"version": version, "previous_version": "1.5.0", "deployed_at": T0, "window_s": 30.0, "healthy": healthy,
            "requests": requests, "errors": int(requests * error_rate), "error_rate": error_rate, "p95_ms": p95_ms,
            "by_path": {}, **extra}


class Rig:
    """A platform with one incident under canary observation, and a clock the test moves."""

    def __init__(self, repo, service, state=None, open_incident=True, **canary):
        self.metrics, self.now = Metrics(), T0
        cfg = CanaryPolicy(**{"window_s": 30, "interval_s": 10, "min_requests": 20, "max_failed_checks": 3,
                              "timeout_s": 120, **canary})
        self.p = build(TestClientServiceClient(service), repo, policy=Policy(canary=cfg), reasoner=RuleReasoner(),
                       thresholds=Thresholds(cooldown_s=0, baseline=BaselineConfig(warmup=5)), metrics=self.metrics,
                       state=state)
        self.p.canary.clock = lambda: self.now
        if open_incident:
            self.p.ctx.incidents.add(Incident(
                service="checkout", kind="deploy_regression", signature="checkout:deploy_regression:1.5.0",
                state="canary", context={"metrics": {"version": "1.5.0"}, "canary": new_canary("1.5.0", "1.4.0", T0)}))
        [self.inc] = self.p.ctx.incidents.all()

    def check(self, *snaps, step=10):
        async def run():
            for s in snaps:
                self.metrics.next = s
                await self.p.canary.check_once()
                self.now += step
        asyncio.run(run())
        return self.inc.state

    @property
    def canary(self):
        return self.inc.context["canary"]

    def events(self):
        return [e["topic"] for e in self.p.ctx.bus.audit.entries if e["kind"] == "event"]


@pytest.fixture
def rig(repo, service):
    return Rig(repo, service)


def test_passes_only_after_a_full_clean_window(rig):
    assert rig.check(snap(), snap(), snap()) == "canary"  # clean at 0, 10 and 20 s
    assert rig.events() == []
    assert rig.check(snap()) == "mitigated"               # 30 s
    assert rig.canary["status"] == "passed" and rig.canary["clean_checks"] == 4
    assert rig.events() == [Topics.CANARY_COMPLETED, Topics.RESOLVED]


def test_a_failed_check_starts_the_window_again(rig):
    assert rig.check(snap(), snap(), snap(error_rate=0.2), snap(), snap(), snap()) == "canary"
    assert rig.canary["failed_checks"] == 1
    assert rig.check(snap()) == "mitigated"


@pytest.mark.parametrize("bad, why", [
    (snap(error_rate=0.2), "error rate 20.0% over 50 requests (ceiling)"),
    (snap(p95_ms=900), "p95 900 ms"),
    (snap(healthy=False), "unhealthy"),
    (snap(requests=0, healthy=False, version=None), "unhealthy"),  # Prometheus: target down
    (ConnectionRefusedError("down"), "service unreachable: ConnectionRefusedError"),
])
def test_a_release_that_stays_bad_is_escalated_not_mitigated(rig, bad, why):
    assert rig.check(snap(), bad, bad) == "canary"
    assert rig.check(bad) == "escalated"
    assert rig.canary["status"] == "failed" and why in rig.canary["reason"]
    assert "canary failed after rollback to 1.4.0" in rig.inc.timeline[-1]["reason"]
    assert rig.events() == [Topics.CANARY_COMPLETED, Topics.ESCALATED]


def test_flapping_release_fails_although_it_is_never_bad_twice_in_a_row(rig):
    bad = snap(error_rate=0.2)
    assert rig.check(snap(), bad, snap(), bad, snap(), bad) == "escalated"


def test_learned_baseline_applies_under_the_ceiling_and_is_not_taught(rig):
    for _ in range(6):
        rig.p.monitor.assess(snap(p95_ms=20))
    samples = rig.p.monitor.baseline.judge("p95_ms", 20).samples
    slow = snap(p95_ms=300)  # under the 500 ms ceiling, far above normal
    assert rig.check(slow, slow, slow) == "escalated"
    assert "p95 300 ms" in rig.canary["reason"] and "baseline" in rig.canary["reason"]
    assert rig.p.monitor.baseline.judge("p95_ms", 20).samples == samples


@pytest.mark.parametrize("quiet", [snap(requests=3), snap(requests=0), MetricsUnavailable("prometheus is down")])
def test_no_evidence_is_inconclusive_never_a_pass(rig, quiet):
    assert rig.check(snap(), *[quiet] * 11) == "canary"
    assert rig.check(quiet) == "escalated"
    assert rig.canary["status"] == "inconclusive" and rig.canary["failed_checks"] == 0
    assert Topics.RESOLVED not in rig.events()


def test_a_gap_in_the_evidence_breaks_the_clean_window(rig):
    assert rig.check(snap(), snap(), snap(requests=2), snap(), snap(), snap()) == "canary"
    assert rig.check(snap()) == "mitigated"


def test_snapshots_of_the_old_release_are_waited_out_not_blamed(rig):
    old = snap(version="1.5.0", error_rate=1.0, healthy=False)
    assert rig.check(old, old, old, old, ConnectionRefusedError("restarting")) == "canary"
    assert rig.canary["failed_checks"] == 0 and rig.canary["seen_at"] is None
    assert rig.check(snap(), snap(), snap(), snap()) == "mitigated"


def test_release_that_never_shows_up_is_escalated(rig):
    assert rig.check(*[snap(version="1.5.0")] * 13) == "escalated"
    assert "metrics still show version 1.5.0, not 1.4.0" in rig.canary["reason"]


def test_a_new_deploy_during_the_canary_ends_it(rig):
    assert rig.check(snap(), snap(version="1.6.0")) == "escalated"
    assert "release changed to 1.6.0" in rig.canary["reason"]


def test_restart_observes_again_from_the_start_without_a_second_rollback(repo, service):
    state = MemoryStateBackend()
    first = Rig(repo, service, state)
    first.check(snap(), snap(), snap())  # one clean check short of passing

    second = Rig(repo, service, state, open_incident=False)
    second.now = T0 + 3600  # down for an hour: past the timeout, and nobody watched

    async def start():
        await second.p.start(poll=False)
        await second.p.ctx.bus.drain()
        await second.p.stop()
    asyncio.run(start())
    assert [(r.state, r.action) for r in second.p.resumed] == [("canary", "wait")]
    assert second.check(snap(), snap(), snap()) == "canary"
    assert second.canary["started_at"] == T0 + 3600
    assert second.check(snap()) == "mitigated"
    assert Topics.ACTION_EXECUTED not in second.events()


def test_redelivered_approval_does_not_roll_back_again(rig):
    approved = Event(topic=Topics.APPROVAL_DECIDED, source="t", incident_id=rig.inc.id,
                     payload={"action": "rollback", "status": "approved", "decided_by": "alice",
                              "details": {"to_version": "1.4.0"}})
    [rollback] = [a for a in rig.p.agents if a.name == "rollback"]
    asyncio.run(rollback.handle(approved))
    assert rig.inc.state == "canary" and rig.events() == []


def test_gate_never_offers_the_release_that_was_rolled_back(rig):
    """After a rollback the previous version is the bad one. If the restored release then misbehaves
    too, "roll back to the previous version" would put the bad release back."""
    inc = rig.p.ctx.incidents.add(Incident(service="checkout", kind="deploy_regression", signature="again",
                                           context={"metrics": snap(error_rate=0.5)}))
    dx = Diagnosis(category="bad_deploy", summary="s", root_cause="r", suspected_files=[], confidence=0.8,
                   recommended_action="rollback")
    [gate] = [a for a in rig.p.agents if a.name == "gate"]
    asyncio.run(gate.handle(Event(topic=Topics.DIAGNOSIS, source="t", incident_id=inc.id, payload=dx.model_dump())))
    assert inc.state == "escalated" and "1.5.0 refused" in inc.timeline[-1]["reason"]
    assert rig.p.ctx.approvals.pending() == []


def test_timeout_must_leave_room_for_the_window():
    with pytest.raises(ValidationError):
        CanaryPolicy(window_s=60, timeout_s=60)


def test_policy_file_configures_the_canary():
    import os

    from tests.conftest import ROOT
    assert Policy.load(os.path.join(ROOT, "policy.yaml")).canary == CanaryPolicy()
