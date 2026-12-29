"""Full pipeline against the in-process service: anomaly -> incident -> ... -> PR / rollback."""
import asyncio
import subprocess

from remediator.agents.monitor import Thresholds
from remediator.events import Topics
from remediator.orchestrator import build
from remediator.policy import CanaryPolicy, Policy
from remediator.reasoner import RuleReasoner
from remediator.service_client import TestClientServiceClient


def make(repo, service, **policy_kw):
    policy_kw.setdefault("canary", CanaryPolicy(window_s=0.01, min_requests=5))
    p = build(TestClientServiceClient(service), repo, policy=Policy(**policy_kw), reasoner=RuleReasoner(),
              thresholds=Thresholds(min_requests=5, cooldown_s=0))
    return p


def send(service, n, coupon=None):
    for _ in range(n):
        service.post("/checkout", json={"items": [{"sku": "a", "price_cents": 100, "qty": 1}], "coupon": coupon})


def topics(p):
    return [e["topic"] for e in p.ctx.bus.audit.entries if e["kind"] == "event"]


def test_code_bug_to_pr(repo, service):
    async def run():
        p = make(repo, service, allow_bot_approvers=True)
        await p.start(poll=False)
        send(service, 6, "WINTER25")
        assert await p.monitor.check_once() == ["error_spike"]
        await p.ctx.bus.drain()
        [apr] = p.ctx.approvals.pending()
        assert apr.action == "open_pr" and "+    if code not in COUPONS:" in apr.details["diff"]
        await p.ctx.approvals.decide(apr.id, True, "alice")
        await p.ctx.bus.drain()
        await p.stop()
        return p

    p = asyncio.run(run())
    [inc] = p.ctx.incidents.all()
    assert inc.state == "pr_opened"
    for t in (Topics.REPRO, Topics.FIX_PROPOSED, Topics.FIX_VERIFIED, Topics.PR_OPENED):
        assert t in topics(p)
    files = subprocess.run(["git", "-C", repo, "show", "--name-only", "--format=", f"remediation/{inc.id}"],
                           capture_output=True, text=True, check=True).stdout.split()
    assert files == ["app/pricing.py", f"tests/regression/test_{inc.id.replace('-', '_')}.py"]
    # main is untouched: nothing merges automatically
    assert "if code not in COUPONS" not in open(f"{repo}/app/pricing.py").read()


def test_denied_approval_escalates_and_duplicates_are_folded(repo, service):
    async def run():
        p = make(repo, service)
        await p.start(poll=False)
        send(service, 6, "WINTER25")
        await p.monitor.check_once()
        await p.ctx.bus.drain()
        await p.monitor.check_once()  # same signature again
        await p.ctx.bus.drain()
        [apr] = p.ctx.approvals.pending()
        await p.ctx.approvals.decide(apr.id, False, "alice", "want a different fix")
        await p.ctx.bus.drain()
        await p.stop()
        return p

    p = asyncio.run(run())
    [inc] = p.ctx.incidents.all()
    assert inc.state == "escalated"
    assert Topics.PR_OPENED not in topics(p)


def test_bot_cannot_approve_by_default(repo, service):
    import pytest

    from remediator.approvals import ApprovalError

    async def run():
        p = make(repo, service)
        await p.start(poll=False)
        send(service, 6, "WINTER25")
        await p.monitor.check_once()
        await p.ctx.bus.drain()
        [apr] = p.ctx.approvals.pending()
        with pytest.raises(ApprovalError):
            await p.ctx.approvals.decide(apr.id, True, "bot", approver_is_bot=True)
        await p.stop()

    asyncio.run(run())


def test_bad_deploy_rolls_back(repo, service):
    async def run():
        p = make(repo, service)
        await p.start(poll=False)
        service.post("/internal/deploy", json={"version": "1.5.0", "bad": True})
        send(service, 6)
        assert await p.monitor.check_once() == ["deploy_regression"]
        await p.ctx.bus.drain()
        [apr] = p.ctx.approvals.pending()
        assert apr.action == "rollback" and apr.details["to_version"] == "1.4.0"
        await p.ctx.approvals.decide(apr.id, True, "alice")
        await p.ctx.bus.drain()
        [inc] = p.ctx.incidents.all()
        assert inc.state == "canary"  # 1.4.0 is back and healthy, but has not served anything yet
        await p.canary.check_once()
        assert inc.state == "canary" and Topics.RESOLVED not in topics(p)
        send(service, 6)
        await p.canary.check_once()
        await asyncio.sleep(0.02)
        await p.canary.check_once()
        await p.stop()
        return p

    p = asyncio.run(run())
    [inc] = p.ctx.incidents.all()
    assert inc.state == "mitigated" and inc.context["canary"]["status"] == "passed"
    assert topics(p)[-2:] == [Topics.CANARY_COMPLETED, Topics.RESOLVED]
    assert service.get("/health").json()["version"] == "1.4.0"


def test_observe_mode_takes_no_action(repo, service):
    async def run():
        p = make(repo, service, autonomy="observe")
        await p.start(poll=False)
        send(service, 6, "WINTER25")
        await p.monitor.check_once()
        await p.ctx.bus.drain()
        await p.stop()
        return p

    p = asyncio.run(run())
    assert not p.ctx.approvals.pending()
    assert Topics.POLICY_VIOLATION in topics(p)
    assert p.ctx.incidents.all()[0].state == "escalated"
