"""Work left mid-pipeline by a restart is re-driven, and the Redis bus re-delivers what it holds."""
import asyncio
import json
import shutil
import subprocess
import time

import pytest

from remediator.agents import DiagnosisAgent, FixAgent, GateAgent, PRAgent, ReproAgent, VerifyAgent
from remediator.agents.monitor import Thresholds
from remediator.bus import RedisStreamsBus
from remediator.events import Event, Topics
from remediator.incidents import Incident, IncidentStore
from remediator.orchestrator import build
from remediator.policy import Policy
from remediator.reasoner import RuleReasoner
from remediator.recovery import resume_incidents
from remediator.service_client import TestClientServiceClient
from remediator.state import MemoryStateBackend


def make(repo, service, backend, without=(), bus=None, policy=None):
    """A platform whose `without` agents are missing, as if it died before they could run."""
    p = build(TestClientServiceClient(service), repo, policy=policy or Policy(), reasoner=RuleReasoner(),
              thresholds=Thresholds(min_requests=5, cooldown_s=0), state=backend, bus=bus)
    p.agents = [a for a in p.agents if not isinstance(a, tuple(without))]
    return p


def break_checkout(service):
    for _ in range(6):
        service.post("/checkout", json={"items": [{"sku": "a", "price_cents": 100, "qty": 1}],
                                        "coupon": "WINTER25"})


async def first_run(repo, service, backend, without):
    p = make(repo, service, backend, without)
    await p.start(poll=False)
    break_checkout(service)
    assert await p.monitor.check_once() == ["error_spike"]
    await p.ctx.bus.drain()
    await p.stop()
    [inc] = p.ctx.incidents.all()
    return inc


# (agent missing in the first run, state it leaves the incident in, event recovery re-drives with)
STUCK = [
    (DiagnosisAgent, "open", Topics.INCIDENT_OPENED),
    (ReproAgent, "diagnosing", Topics.INCIDENT_OPENED),
    (FixAgent, "reproducing", Topics.DIAGNOSIS),
    (VerifyAgent, "fixing", Topics.REPRO),
    (GateAgent, "verifying", Topics.FIX_PROPOSED),
]


@pytest.mark.parametrize("missing,stuck_state,redrive", STUCK, ids=[s[1] for s in STUCK])
def test_stuck_incident_is_resumed_and_completes(repo, service, missing, stuck_state, redrive):
    backend = MemoryStateBackend()

    async def run():
        inc = await first_run(repo, service, backend, [missing])
        assert inc.state == stuck_state

        p = make(repo, service, backend)
        await p.start(poll=False)
        assert [(r.incident_id, r.action) for r in p.resumed] == [(inc.id, f"redrive:{redrive}")]
        await p.ctx.bus.drain()
        inc = p.ctx.incidents.get(inc.id)
        assert inc.state == "awaiting_approval"
        [apr] = p.ctx.approvals.pending()
        await p.ctx.approvals.decide(apr.id, True, "alice")
        await p.ctx.bus.drain()
        await p.stop()
        return p.ctx.incidents.get(inc.id)

    inc = asyncio.run(run())
    assert inc.state == "pr_opened"
    resumed = [t for t in inc.timeline if t["what"] == "resumed after restart"]
    assert len(resumed) == 1 and resumed[0]["stage"] == stuck_state and resumed[0]["redrive"] == redrive
    # a re-run fix stage still counts against max_fix_attempts
    assert inc.fix_attempts == (2 if stuck_state == "fixing" else 1)
    assert inc.context["resumes"] == 1


def test_resumes_are_capped_then_escalated(repo, service):
    backend = MemoryStateBackend()
    max_resumes = Policy().recovery.max_resumes

    async def run():
        inc = await first_run(repo, service, backend, [DiagnosisAgent])
        actions = []
        for _ in range(max_resumes + 1):  # the stage keeps dying with the process
            p = make(repo, service, backend, [DiagnosisAgent])
            await p.start(poll=False)
            await p.ctx.bus.drain()
            await p.stop()
            actions += [r.action for r in p.resumed]
        return inc.id, actions

    inc_id, actions = asyncio.run(run())
    assert actions == [f"redrive:{Topics.INCIDENT_OPENED}"] * max_resumes + ["escalate"]
    inc = IncidentStore(backend).get(inc_id)
    assert inc.state == "escalated"
    assert "after 2 automatic resumes" in inc.timeline[-1]["reason"]


def test_approved_action_interrupted_is_escalated_not_repeated(repo, service):
    backend = MemoryStateBackend()

    async def run():
        p = make(repo, service, backend, [PRAgent])
        await p.start(poll=False)
        break_checkout(service)
        await p.monitor.check_once()
        await p.ctx.bus.drain()
        [apr] = p.ctx.approvals.pending()
        await p.ctx.approvals.decide(apr.id, True, "alice")  # approved, but the PR never got opened
        await p.ctx.bus.drain()
        await p.stop()

        p = make(repo, service, backend)
        await p.start(poll=False)
        await p.ctx.bus.drain()
        await p.stop()
        return p

    p = asyncio.run(run())
    [r] = p.resumed
    assert r.action == "escalate" and "approved by alice" in r.reason
    [inc] = p.ctx.incidents.all()
    assert inc.state == "escalated"
    branches = subprocess.run(["git", "-C", repo, "branch", "--list", "remediation/*"], capture_output=True,
                              text=True, check=True).stdout
    assert branches.strip() == ""  # the approved action was not executed a second time


def test_pending_approval_is_left_alone_and_resume_can_be_disabled(repo, service):
    backend = MemoryStateBackend()

    async def run():
        await first_run(repo, service, backend, [])
        p = make(repo, service, backend)
        await p.start(poll=False)
        assert [r.action for r in p.resumed] == ["wait"]
        await p.stop()

        store = IncidentStore(backend)
        store.add(Incident(service="checkout", kind="deploy_regression", signature="x", state="mitigating"))
        policy = Policy()
        policy.recovery.resume_on_start = False
        p = make(repo, service, backend, policy=policy)
        await p.start(poll=False)
        assert p.resumed == []
        await p.stop()

        p = make(repo, service, backend)
        await p.start(poll=False)
        await p.ctx.bus.drain()
        await p.stop()
        return p

    p = asyncio.run(run())
    by_state = {r.state: r for r in p.resumed}
    assert by_state["awaiting_approval"].action == "wait"
    assert by_state["mitigating"].action == "escalate" and "rollback" in by_state["mitigating"].reason


def test_in_flight_incidents_are_not_driven_twice(repo, service):
    async def run():
        p = make(repo, service, MemoryStateBackend())
        inc = p.ctx.incidents.add(Incident(service="checkout", kind="error_spike", signature="s"))
        resumed = await resume_incidents(p.ctx, in_flight={inc.id})
        return resumed, p.ctx.bus.audit.entries

    resumed, audit = asyncio.run(run())
    assert [r.action for r in resumed] == ["wait"]
    assert not [e for e in audit if e["kind"] == "event"]


# ---------------------------------------------------------------- Redis Streams redelivery

@pytest.fixture(scope="module")
def redis_url(tmp_path_factory):
    if not shutil.which("redis-server"):
        pytest.skip("redis-server not installed")
    proc = subprocess.Popen(["redis-server", "--port", "6393", "--save", "", "--appendonly", "no",
                             "--dir", str(tmp_path_factory.mktemp("redis"))], stdout=subprocess.DEVNULL)
    time.sleep(0.5)
    yield "redis://127.0.0.1:6393/0"
    proc.terminate()
    proc.wait()


async def until(pred, timeout=10.0):
    end = time.time() + timeout
    while time.time() < end:
        if pred():
            return
        await asyncio.sleep(0.05)
    raise TimeoutError


def test_redis_claims_work_of_a_dead_consumer_and_dead_letters_poison(redis_url):
    import redis

    prefix = f"t{time.time_ns()}"
    raw = redis.Redis.from_url(redis_url, decode_responses=True)

    async def run():
        # A replica named "dead" reads two messages and dies without acking them.
        bus = RedisStreamsBus(redis_url, prefix=prefix, consumer="dead")
        bus.subscribe("t", "g", None)
        await bus._ensure_group(f"{prefix}:t", "g")
        for n in range(2):
            await bus.publish(Event(topic="t", source="test", incident_id=f"inc-{n}", payload={"n": n}))
        raw.xreadgroup("g", "dead", {f"{prefix}:t": ">"})
        await bus.publish(Event(topic="t", source="test", incident_id="inc-2", payload={"n": 2}))
        assert await bus.in_flight_incidents() == {"inc-0", "inc-1", "inc-2"}  # 2 pending + 1 unread
        await bus.stop()

        # Message 0 has also crashed a consumer before: one more delivery makes it poison.
        first = raw.xrange(f"{prefix}:t", count=1)[0][0]
        raw.xclaim(f"{prefix}:t", "g", "dead", 0, [first])

        got, dead = [], []

        async def handler(ev):
            got.append(ev.payload["n"])

        async def dl(ev):
            dead.append(ev)

        live = RedisStreamsBus(redis_url, prefix=prefix, consumer="live", claim_idle_ms=0, max_deliveries=2,
                               block_ms=100)
        live.subscribe("t", "g", handler)
        live.subscribe(Topics.DEAD_LETTER, "dlq", dl)
        await live.start()
        await until(lambda: sorted(got) == [1, 2] and dead)
        assert await live.in_flight_incidents() == set()
        await live.stop()
        return got, dead

    got, dead = asyncio.run(run())
    assert sorted(got) == [1, 2]
    assert dead[0].incident_id == "inc-0" and "delivered 3 times" in dead[0].payload["error"]
    assert raw.xpending(f"{prefix}:t", "g")["pending"] == 0


def test_redis_in_flight_ignores_observers(redis_url):
    """A notifier added to an existing deployment has the whole stream unread; that is not pending work."""
    async def run():
        bus = RedisStreamsBus(redis_url, prefix=f"t{time.time_ns()}")
        await bus.publish(Event(topic="t", source="test", incident_id="inc-0"))
        bus.subscribe("t", "notifier", None, observer=True)
        assert await bus.in_flight_incidents() == set()
        bus.subscribe("t", "worker", None)
        assert await bus.in_flight_incidents() == {"inc-0"}
        await bus.stop()

    asyncio.run(run())


def test_redis_consumer_name_is_stable_across_restarts(redis_url, monkeypatch):
    import redis

    prefix = f"t{time.time_ns()}"
    raw = redis.Redis.from_url(redis_url, decode_responses=True)
    monkeypatch.setenv("REMEDIATOR_CONSUMER", "pod-0")

    async def run():
        bus = RedisStreamsBus(redis_url, prefix=prefix)
        assert bus.consumer == "pod-0"
        bus.subscribe("t", "g", None)
        await bus._ensure_group(f"{prefix}:t", "g")
        await bus.publish(Event(topic="t", source="test", payload={"n": 7}))
        raw.xreadgroup("g", "pod-0", {f"{prefix}:t": ">"})  # read, then the process dies
        await bus.stop()

        got = []

        async def handler(ev):
            got.append(ev.payload["n"])

        # Same pod restarts: its own pending message comes back at once, no idle wait needed.
        again = RedisStreamsBus(redis_url, prefix=prefix, claim_idle_ms=3_600_000, block_ms=100)
        again.subscribe("t", "g", handler)
        await again.start()
        await until(lambda: got == [7])
        await again.stop()

    asyncio.run(run())
    assert raw.xpending(f"{prefix}:t", "g")["pending"] == 0


def test_redis_platform_restart_lets_the_bus_finish_in_flight_work(redis_url, repo, service):
    """With a durable bus the unread event is delivered after restart, and recovery does not run it twice."""
    prefix = f"t{time.time_ns()}"
    backend = MemoryStateBackend()

    def bus():
        return RedisStreamsBus(redis_url, prefix=prefix, consumer="pod-0", block_ms=100)

    async def run():
        p = make(repo, service, backend, [VerifyAgent], bus=bus())
        await p.start(poll=False)
        break_checkout(service)
        await p.monitor.check_once()
        await until(lambda: any(e["kind"] == "event" and e["topic"] == Topics.FIX_PROPOSED
                                for e in p.ctx.bus.audit.entries), timeout=60)
        await asyncio.sleep(0.3)  # let the publish land and the fix consumer ack
        await p.stop()  # fix.proposed is on the stream, but no verify consumer has read it

        p = make(repo, service, backend, bus=bus())
        await p.start(poll=False)
        [inc] = p.ctx.incidents.all()
        assert [r.action for r in p.resumed] == ["wait"]
        await until(lambda: p.ctx.approvals.pending(), timeout=60)
        await asyncio.sleep(0.5)  # nothing else should arrive
        await p.stop()
        return p.ctx.incidents.get(inc.id), p.ctx.approvals.pending()

    inc, pending = asyncio.run(run())
    assert inc.state == "awaiting_approval" and inc.fix_attempts == 1 and len(pending) == 1
    assert "resumes" not in inc.context
    assert json.loads(json.dumps(inc.context["diff"]))
