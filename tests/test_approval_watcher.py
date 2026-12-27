"""Approval deadlines: one reminder before expiry, an escalation after it, and never an action."""
import asyncio
import subprocess
import time

import pytest

from remediator.agents.monitor import Thresholds
from remediator.approvals import ApprovalError
from remediator.events import Topics
from remediator.incidents import Incident
from remediator.notify import Channel
from remediator.orchestrator import build
from remediator.policy import Policy
from remediator.reasoner import RuleReasoner
from remediator.service_client import TestClientServiceClient
from remediator.state import MemoryStateBackend


class Inbox(Channel):
    name = "inbox"

    def __init__(self):
        self.sent = []

    def send(self, n):
        self.sent.append(n)


def platform(repo, service, inbox=None, state=None, **policy_kw):
    return build(TestClientServiceClient(service), repo, policy=Policy(**policy_kw), reasoner=RuleReasoner(),
                 thresholds=Thresholds(min_requests=5, cooldown_s=0), state=state,
                 notify=[inbox] if inbox else [])


async def waiting(p, action="open_pr"):
    """An incident parked on an approval request."""
    inc = p.ctx.incidents.add(Incident(service="checkout", kind="error_spike", signature="s",
                                       state="awaiting_approval"))
    return inc, await p.ctx.approvals.request(inc.id, action, "fix it", {"diff": "+x"}, source="gate")


def age(req, seconds):
    """Pretend the request was filed `seconds` earlier."""
    req.created_at -= seconds
    req.expires_at -= seconds


def events(p, topic):
    return [e for e in p.ctx.bus.audit.entries if e["kind"] == "event" and e["topic"] == topic]


def test_undecided_fix_is_reminded_once_then_escalated_and_never_applied(repo, service):
    async def run():
        inbox = Inbox()
        p = platform(repo, service, inbox)
        await p.start(poll=False)
        for _ in range(6):
            service.post("/checkout", json={"items": [{"sku": "a", "price_cents": 100, "qty": 1}],
                                            "coupon": "WINTER25"})
        await p.monitor.check_once()
        await p.ctx.bus.drain()
        [req] = p.ctx.approvals.pending()

        async def tick():
            await p.approval_watcher.check_once()
            await p.ctx.bus.drain()

        await tick()
        assert [n.kind for n in inbox.sent] == ["approval_requested"]  # too early to remind
        age(req, 3600 - 600)
        await tick()
        await tick()
        assert [n.kind for n in inbox.sent] == ["approval_requested", "approval_reminder"]
        assert "10 min left" in inbox.sent[1].title and inbox.sent[1].approval_id == req.id
        assert "+    if code not in COUPONS:" in inbox.sent[1].diff

        age(req, 601)
        await tick()
        await tick()
        with pytest.raises(ApprovalError, match="expired"):
            await p.ctx.approvals.decide(req.id, True, "alice")
        await p.ctx.bus.drain()
        await p.stop()
        return p, inbox, req

    p, inbox, req = asyncio.run(run())
    [inc] = p.ctx.incidents.all()
    assert inc.state == "escalated"
    assert [n.kind for n in inbox.sent][2:] == ["incident_escalated"]
    assert f"approval {req.id} for open_pr expired after 60 min" in inbox.sent[2].text
    assert [e["status"] for e in p.ctx.bus.audit.entries if e["kind"] == "approval"] == ["expired"]
    assert not events(p, Topics.PR_OPENED)
    branches = subprocess.run(["git", "-C", repo, "branch", "--list", "remediation/*"], check=True,
                              capture_output=True, text=True).stdout
    assert branches == ""


def test_expiry_noticed_first_by_another_reader_still_escalates(repo, service):
    async def run():
        p = platform(repo, service)
        inc, req = await waiting(p)
        age(req, 3601)
        assert p.ctx.approvals.pending() == []  # e.g. GET /approvals marks it expired
        await p.approval_watcher.check_once()
        assert inc.state == "escalated"
        assert len(events(p, Topics.ESCALATED)) == 1

    asyncio.run(run())


@pytest.mark.parametrize("approved", [True, False])
def test_decided_requests_are_left_to_their_agents(repo, service, approved):
    async def run():
        p = platform(repo, service)
        inc, req = await waiting(p)
        await p.ctx.approvals.decide(req.id, approved, "alice")
        age(req, 7200)
        await p.approval_watcher.check_once()
        assert inc.state == "awaiting_approval"  # bus not started, so its agent has not run yet
        assert not events(p, Topics.APPROVAL_REMINDER) and not events(p, Topics.ESCALATED)

    asyncio.run(run())


@pytest.mark.parametrize("timeout,lead,elapsed,due", [
    (3600, 900, 2690, False), (3600, 900, 2710, True),
    (600, 900, 290, False), (600, 900, 310, True),  # a lead longer than the timeout: halfway
    (3600, 0, 3590, False),  # turned off
])
def test_when_a_reminder_is_due(repo, service, timeout, lead, elapsed, due):
    async def run():
        p = platform(repo, service, approval_timeout_s=timeout, approval_reminder_s=lead)
        _, req = await waiting(p)
        age(req, elapsed)
        assert bool(p.ctx.approvals.reminders_due()) is due

    asyncio.run(run())


def test_reminder_is_not_repeated_after_a_restart(repo, service):
    async def run():
        state = MemoryStateBackend()
        first = platform(repo, service, state=state)
        _, req = await waiting(first)
        age(req, 3000)
        await first.approval_watcher.check_once()
        assert len(events(first, Topics.APPROVAL_REMINDER)) == 1
        second = platform(repo, service, state=state)
        await second.approval_watcher.check_once()
        assert second.ctx.approvals.get(req.id).reminded_at
        assert not events(second, Topics.APPROVAL_REMINDER)

    asyncio.run(run())


def test_failed_reminder_is_tried_again(repo, service, monkeypatch):
    async def run():
        p = platform(repo, service)
        _, req = await waiting(p)
        age(req, 3000)
        publish = p.ctx.bus.publish

        async def down(event):
            raise ConnectionError

        monkeypatch.setattr(p.ctx.bus, "publish", down)
        with pytest.raises(ConnectionError):
            await p.approval_watcher.check_once()
        monkeypatch.setattr(p.ctx.bus, "publish", publish)
        await p.approval_watcher.check_once()
        assert len(events(p, Topics.APPROVAL_REMINDER)) == 1

    asyncio.run(run())


def test_watcher_runs_on_its_own_timer_and_survives_errors(repo, service, monkeypatch):
    async def run():
        p = platform(repo, service)
        p.approval_watcher.interval_s = 0.01
        inc, req = await waiting(p)
        age(req, 3601)
        real, calls = p.ctx.approvals.for_incident, []

        def flaky(incident_id):
            calls.append(incident_id)
            if len(calls) == 1:
                raise ConnectionError
            return real(incident_id)

        monkeypatch.setattr(p.ctx.approvals, "for_incident", flaky)
        # resume=False: otherwise startup recovery would be the one to escalate it
        await p.start(resume=False)
        end = time.time() + 5
        while inc.state != "escalated" and time.time() < end:
            await asyncio.sleep(0.01)
        await p.stop()
        assert inc.state == "escalated" and len(calls) >= 2
        assert p.approval_watcher._task.done()

    asyncio.run(run())


def test_negative_reminder_lead_is_rejected():
    with pytest.raises(ValueError):
        Policy(approval_reminder_s=-1)
