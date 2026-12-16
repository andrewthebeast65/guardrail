"""Incidents and approvals survive a platform restart."""
import asyncio
import shutil
import subprocess
import time

import pytest

from remediator.agents.monitor import Thresholds
from remediator.approvals import ApprovalError, ApprovalService
from remediator.bus import InMemoryBus
from remediator.incidents import Incident, IncidentStore
from remediator.orchestrator import build
from remediator.policy import Policy
from remediator.reasoner import RuleReasoner
from remediator.service_client import TestClientServiceClient
from remediator.state import MemoryStateBackend, RedisStateBackend


def check_incident_roundtrip(backend):
    store = IncidentStore(backend)
    a = store.add(Incident(service="checkout", kind="error_spike", signature="sig-a", opened_at=1.0))
    b = store.add(Incident(service="checkout", kind="latency_spike", signature="sig-b", opened_at=2.0))
    store.transition(a.id, "diagnosing")
    store.update_context(a.id, diagnosis={"category": "code_bug"})
    store.note(a.id, "diagnosed", confidence=0.9)
    store.transition(b.id, "resolved")

    restarted = IncidentStore(backend)
    assert [i.id for i in restarted.all()] == [a.id, b.id]
    got = restarted.get(a.id)
    assert got == store.get(a.id)
    assert got.state == "diagnosing" and got.context["diagnosis"] == {"category": "code_bug"}
    assert [t["what"] for t in got.timeline] == ["open -> diagnosing", "diagnosed"]
    # dedup and the open-incident cap keep working across the restart
    assert restarted.open_with_signature("sig-a").id == a.id
    assert restarted.open_with_signature("sig-b") is None
    assert restarted.open_count() == 1


def check_approval_roundtrip(backend):
    async def run():
        svc = ApprovalService(InMemoryBus(), Policy(), backend)
        keep = await svc.request("inc-1", "open_pr", "fix it", {"diff": "+x"}, source="test")
        done = await svc.request("inc-2", "rollback", "roll back", {}, source="test")
        stale = await svc.request("inc-3", "rollback", "too late", {}, source="test")
        await svc.decide(done.id, False, "alice", "no")
        stale.expires_at = 0
        assert [r.id for r in svc.pending()] == [keep.id]  # expiry is persisted too

        restarted = ApprovalService(InMemoryBus(), Policy(), backend)
        assert [r.id for r in restarted.pending()] == [keep.id]
        assert restarted.get(keep.id).details == {"diff": "+x"}
        assert restarted.get(done.id).status == "denied" and restarted.get(done.id).decided_by == "alice"
        assert restarted.get(stale.id).status == "expired"
        with pytest.raises(ApprovalError):  # a decided request stays decided after a restart
            await restarted.decide(done.id, True, "mallory")
        await restarted.decide(keep.id, True, "bob")
        assert ApprovalService(InMemoryBus(), Policy(), backend).get(keep.id).status == "approved"

    asyncio.run(run())


def check_platform_restart(repo, service, backend):
    """An approval requested before a restart can be granted after it, and the PR still opens."""

    def make():
        return build(TestClientServiceClient(service), repo, policy=Policy(), reasoner=RuleReasoner(),
                     thresholds=Thresholds(min_requests=5, cooldown_s=0), state=backend)

    async def run():
        first = make()
        await first.start(poll=False)
        for _ in range(6):
            service.post("/checkout", json={"items": [{"sku": "a", "price_cents": 100, "qty": 1}],
                                            "coupon": "WINTER25"})
        assert await first.monitor.check_once() == ["error_spike"]
        await first.ctx.bus.drain()
        [apr] = first.ctx.approvals.pending()
        await first.stop()  # crash / redeploy while the approval waits

        second = make()
        await second.start(poll=False)
        [inc] = second.ctx.incidents.all()
        assert inc.state == "awaiting_approval" and inc.context["diff"]
        assert [a.id for a in second.ctx.approvals.pending()] == [apr.id]
        # the same anomaly after the restart folds into the restored incident
        assert await second.monitor.check_once() == ["error_spike"]
        await second.ctx.bus.drain()
        assert len(second.ctx.incidents.all()) == 1
        await second.ctx.approvals.decide(apr.id, True, "alice")
        await second.ctx.bus.drain()
        await second.stop()
        return inc.id

    inc_id = asyncio.run(run())
    inc = IncidentStore(backend).get(inc_id)
    assert inc.state == "pr_opened"
    whats = [t["what"] for t in inc.timeline]
    assert whats[0] == "opened" and "duplicate anomaly suppressed" in whats
    subprocess.run(["git", "-C", repo, "rev-parse", "--verify", f"remediation/{inc_id}"], check=True,
                   capture_output=True)


def test_incidents_survive_restart():
    check_incident_roundtrip(MemoryStateBackend())


def test_approvals_survive_restart():
    check_approval_roundtrip(MemoryStateBackend())


def test_pending_approval_survives_platform_restart(repo, service):
    check_platform_restart(repo, service, MemoryStateBackend())


def test_no_backend_keeps_state_in_process_only():
    store = IncidentStore()
    store.add(Incident(service="s", kind="k", signature="x"))
    assert len(store.all()) == 1 and IncidentStore().all() == []


@pytest.fixture(scope="module")
def redis_url(tmp_path_factory):
    if not shutil.which("redis-server"):
        pytest.skip("redis-server not installed")
    proc = subprocess.Popen(["redis-server", "--port", "6392", "--save", "", "--appendonly", "no",
                             "--dir", str(tmp_path_factory.mktemp("redis"))], stdout=subprocess.DEVNULL)
    time.sleep(0.5)
    yield "redis://127.0.0.1:6392/0"
    proc.terminate()
    proc.wait()


def redis_backend(url):
    return RedisStateBackend(url, prefix=f"t{time.time_ns()}")


def test_redis_state_backend(redis_url):
    check_incident_roundtrip(redis_backend(redis_url))
    check_approval_roundtrip(redis_backend(redis_url))


def test_redis_platform_restart(redis_url, repo, service):
    check_platform_restart(repo, service, redis_backend(redis_url))
