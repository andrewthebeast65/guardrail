"""Cross-service correlation: which incident is the cause, which is a symptom, and when a symptom closes."""
import asyncio
import time

import pytest

from remediator import correlation
from remediator.agents.monitor import Thresholds
from remediator.events import Topics
from remediator.incidents import Incident
from remediator.orchestrator import Service, build
from remediator.policy import CanaryPolicy, CorrelationPolicy, Policy
from remediator.reasoner import RuleReasoner
from remediator.recovery import resume_incidents


class Fake:
    """A service that reports whatever the test says, and records what is done to it."""

    def __init__(self, name):
        self.name, self.posts = name, []
        self.ok()

    def ok(self, requests=50):
        self.metrics = dict(requests=requests, errors=0, error_rate=0.0, p95_ms=20.0, window_s=30, by_path={},
                            version="1", previous_version=None, deployed_at=0.0, healthy=True)
        self.errors, self.traces = [], []

    def failing(self, dependency=None, failure="http_5xx", type="RuntimeError"):
        self.ok()
        self.metrics.update(errors=50, error_rate=1.0)
        err = {"ts": 0, "type": type, "message": "boom", "request": {"method": "POST", "path": "/x", "json": {}},
               "frames": [{"file": "app/x.py", "line": 1, "func": "x", "code": "x()"}]}
        if dependency:
            err["dependency"] = {"service": dependency, "failure": failure}
        self.errors = [err] * 5

    def slow(self, dependency=None):
        self.ok()
        self.metrics.update(p95_ms=2000.0)
        attrs = {"peer.service": dependency} if dependency else {}
        self.traces = [{"path": None, "status": 200, "duration_ms": 2000, "request": None, "spans": [
            {"id": "a", "parent": None, "name": "call", "start_ms": 0, "duration_ms": 1900, "attributes": attrs}]}]

    def get(self, path):
        return {"/internal/metrics": self.metrics, "/internal/errors": self.errors,
                "/internal/traces": self.traces}[path.split("?")[0]]

    def post(self, path, body):
        self.posts.append((path, body))
        return {}


class Rig:
    """checkout <- storefront, with a clock for the correlation agent that the test moves."""

    def __init__(self, repo, tmp_path, depends_on=("checkout",), reasoner=None, **policy):
        self.checkout, self.storefront = Fake("checkout"), Fake("storefront")
        other = tmp_path / "storefront"
        other.mkdir(exist_ok=True)
        self.p = build(self.checkout, repo, policy=Policy(**policy), reasoner=reasoner or RuleReasoner(),
                       thresholds=Thresholds(min_requests=5, cooldown_s=0),
                       peers=[Service(self.storefront, str(other), depends_on=depends_on)])
        self.skew = 0.0
        self.p.correlation.clock = lambda: time.time() + self.skew

    async def poll(self, *services):
        for s in services or ("checkout", "storefront"):
            await self.p.monitors[s].check_once()
            await self.p.ctx.bus.drain()

    async def tick(self, later=0.0):
        self.skew += later
        await self.p.correlation.check_once()
        await self.p.ctx.bus.drain()

    async def settle(self):
        """Let the hold run out. The fake checkout's incidents escalate at once, so they are finished."""
        await self.tick(16)
        self.skew -= 16

    def incident(self, service):
        return [i for i in self.p.ctx.incidents.all() if i.service == service][-1]

    def topics(self, incident_id):
        return [e["topic"] for e in self.p.ctx.bus.audit.entries
                if e["kind"] == "event" and e["incident_id"] == incident_id]

    def run(self, scenario):
        async def go():
            await self.p.start(poll=False)
            try:
                await scenario()
            finally:
                await self.p.stop()
        asyncio.run(go())


@pytest.fixture
def rig(repo, tmp_path):
    return Rig(repo, tmp_path)


def close(rig, service, state="mitigated"):
    rig.p.ctx.incidents.transition(rig.incident(service).id, state)


def test_symptom_is_linked_even_when_it_fires_first(rig):
    async def scenario():
        rig.checkout.failing()
        rig.storefront.failing("checkout")
        await rig.poll("storefront")
        front = rig.incident("storefront")
        await rig.tick()
        assert front.state == "correlating" and rig.topics(front.id) == []
        await rig.poll("checkout")
        await rig.settle()
        root = rig.incident("checkout")
        assert front.state == "linked" and front.context["correlation"]["caused_by"] == root.id
        assert [a["service"] for a in root.context["affected"]] == ["storefront"]
        # Never diagnosed, no page and nothing proposed: the work happens on the checkout incident.
        assert rig.topics(front.id) == [Topics.CORRELATED]
        await rig.poll("storefront")
        assert len(rig.p.ctx.incidents.all()) == 2 and front.state == "linked"
    rig.run(scenario)


def test_without_an_incident_on_the_dependency_it_is_handled_alone(rig):
    async def scenario():
        rig.storefront.failing("checkout", "unreachable")
        await rig.poll()
        front = rig.incident("storefront")
        await rig.tick(14)
        assert front.state == "correlating"
        await rig.tick(2)
        assert front.state == "escalated"
        assert front.context["diagnosis"]["category"] == "infra"
        assert "checkout" in front.context["diagnosis"]["summary"]
    rig.run(scenario)


def test_a_finished_incident_does_not_take_the_blame_for_the_one_about_to_open(rig):
    """Checkout has a pull request open for one bug when a bad release breaks it in another way, and the
    storefront's monitor sees that first."""
    async def scenario():
        rig.checkout.failing()
        await rig.poll("checkout")
        close(rig, "checkout", "pr_opened")
        rig.storefront.failing("checkout")
        await rig.poll("storefront")
        await rig.tick()
        front = rig.incident("storefront")
        assert front.state == "correlating"
        rig.checkout.metrics.update(version="2", previous_version="1", deployed_at=time.time())
        await rig.poll("checkout")
        await rig.tick()
        root = rig.incident("checkout")
        assert (root.kind, root.state) == ("deploy_regression", "awaiting_approval")
        assert front.context["correlation"]["caused_by"] == root.id
    rig.run(scenario)


def test_failing_together_is_not_enough(rig):
    async def scenario():
        rig.checkout.failing()
        rig.storefront.failing()  # an exception of its own, at the same moment
        await rig.poll()
        await rig.settle()
        assert Topics.DIAGNOSIS in rig.topics(rig.incident("storefront").id)
        assert "affected" not in rig.incident("checkout").context
    rig.run(scenario)


def test_an_undeclared_dependency_is_not_believed(repo, tmp_path):
    rig = Rig(repo, tmp_path, depends_on=())

    async def scenario():
        rig.checkout.failing()
        rig.storefront.failing("checkout")
        await rig.poll()
        assert Topics.DIAGNOSIS in rig.topics(rig.incident("storefront").id)
    rig.run(scenario)


def test_a_slow_dependency_explains_slowness_but_not_500s(rig):
    async def scenario():
        rig.checkout.slow()
        rig.storefront.slow("checkout")
        await rig.poll()
        await rig.settle()
        assert rig.incident("storefront").state == "linked"
        rig.storefront.failing("checkout", "http_5xx")
        await rig.poll("storefront")
        await rig.tick()
        assert rig.incident("storefront").state == "correlating"
    rig.run(scenario)


def test_symptom_closes_only_on_its_own_clean_traffic(rig):
    async def scenario():
        rig.checkout.failing()
        rig.storefront.failing("checkout")
        await rig.poll()
        await rig.settle()
        front = rig.incident("storefront")
        await rig.tick()
        assert front.state == "linked"  # the cause is still open
        close(rig, "checkout")
        await rig.tick()
        await rig.poll("storefront")    # fires again while its window still holds the old errors
        assert front.state == "linked" and len(rig.p.ctx.incidents.all()) == 2
        rig.storefront.ok(requests=1)
        await rig.tick()
        assert front.state == "linked"  # one request proves nothing
        rig.storefront.ok()
        await rig.tick()
        assert front.state == "resolved" and rig.topics(front.id)[-1] == Topics.RESOLVED
    rig.run(scenario)


@pytest.mark.parametrize("after, state", [("failing", "escalated"), ("down", "escalated"), ("idle", "resolved")])
def test_recovery_deadline(rig, after, state):
    async def scenario():
        rig.checkout.failing()
        rig.storefront.failing("checkout")
        await rig.poll()
        await rig.settle()
        close(rig, "checkout")
        if after == "idle":
            rig.storefront.ok(requests=0)
        elif after == "down":
            rig.storefront.metrics = None
        await rig.tick()
        front = rig.incident("storefront")
        assert front.state == "linked"
        await rig.tick(91)
        assert front.state == state
    rig.run(scenario)


def test_an_old_incident_does_not_hide_a_new_failure(rig):
    """The checkout PR is open but its anomaly stopped; now the storefront fails for another reason."""
    async def scenario():
        rig.checkout.failing()
        rig.storefront.failing("checkout")
        await rig.poll()
        await rig.settle()
        front, root = rig.incident("storefront"), rig.incident("checkout")
        close(rig, "checkout", "pr_opened")
        await rig.poll("storefront")
        assert front.state == "linked"  # still current
        rig.p.ctx.incidents.update_context(root.id, last_seen_at=root.opened_at - 301)
        await rig.poll("storefront")
        assert front.state == "correlating" and "caused_by" not in front.context["correlation"]
        await rig.tick(16)
        assert front.state == "escalated" and len(rig.p.ctx.incidents.all()) == 2
    rig.run(scenario)


def test_services_that_call_each_other_do_not_wait_on_each_other(rig):
    store = rig.p.ctx.incidents
    blamed = {"dependency": "checkout", "failure": "timeout"}
    a = store.add(Incident(service="storefront", kind="error_spike", signature="a", state="correlating"))
    b = store.add(Incident(service="checkout", kind="error_spike", signature="b", state="linked",
                           context={"correlation": {"caused_by": a.id}}))
    assert correlation.find_root(store, a, blamed, b.opened_at, 300, final=True) is None
    b.state = "diagnosing"
    assert correlation.find_root(store, a, blamed, b.opened_at, 300, final=False) is b


def test_blame_needs_a_majority_and_never_covers_the_callers_own_bug():
    theirs, own = {"dependency": {"service": "checkout", "failure": "timeout"}}, {}
    assert correlation.blame("error_spike", [theirs, own], None) is None
    assert correlation.blame("error_spike", [theirs, theirs, own], None) == {
        "dependency": "checkout", "failure": "timeout", "share": 0.667}
    assert correlation.blame("deploy_regression", [theirs], None) is None
    spans = {"operations": [{"name": "call", "share": 0.9, "service": "checkout"}], "n_plus_one": None}
    assert correlation.blame("latency_spike", [], spans)["dependency"] == "checkout"
    assert correlation.blame("latency_spike", [], {**spans, "n_plus_one": {"name": "call"}}) is None


def test_rollback_reaches_only_the_service_of_the_incident(repo, tmp_path):
    rig = Rig(repo, tmp_path, canary=CanaryPolicy(window_s=0.01, min_requests=5))

    async def scenario():
        rig.storefront.failing("checkout")
        rig.storefront.metrics.update(version="2", previous_version="1", deployed_at=time.time())
        await rig.poll()
        [apr] = rig.p.ctx.approvals.pending()  # a fresh release is suspected before the dependency
        await rig.p.ctx.approvals.decide(apr.id, True, "alice")
        await rig.p.ctx.bus.drain()
        assert rig.storefront.posts == [("/internal/rollback", {"to_version": "1"})] and rig.checkout.posts == []
        rig.storefront.ok()  # reports version 1 again
        rig.checkout.failing()  # must not count against the storefront's canary
        await rig.p.canary.check_once()
        await asyncio.sleep(0.02)
        await rig.p.canary.check_once()
        assert rig.incident("storefront").state == "mitigated"
    rig.run(scenario)


def test_source_and_sandbox_belong_to_the_service_of_the_incident(rig, repo, tmp_path):
    assert rig.p.ctx.target("checkout").sandbox.repo_root == repo
    front = rig.p.ctx.target("storefront")
    assert front.repo_root == front.sandbox.repo_root == str(tmp_path / "storefront")
    with pytest.raises(LookupError):
        rig.p.ctx.target("payments")


def test_restart_keeps_a_hold_and_drops_a_service_no_longer_monitored(rig):
    async def scenario():
        store = rig.p.ctx.incidents
        held = store.add(Incident(service="storefront", kind="error_spike", signature="a", state="correlating",
                                  context={"correlation": {"dependency": "checkout", "failure": "timeout",
                                                           "hold_until": 0}}))
        gone = store.add(Incident(service="payments", kind="error_spike", signature="b", state="fixing"))
        await resume_incidents(rig.p.ctx)
        assert (held.state, gone.state) == ("correlating", "escalated")
        await rig.tick()
        assert Topics.INCIDENT_OPENED in rig.topics(held.id)
    rig.run(scenario)


def test_the_page_for_the_cause_names_who_else_is_down(rig):
    from remediator.agents.notifier import NotifierAgent
    from remediator.events import Event
    inc = rig.p.ctx.incidents.add(Incident(service="checkout", kind="error_spike", signature="s",
                                           context={"affected": [{"incident_id": "x", "service": "storefront"}]}))
    n = NotifierAgent(rig.p.ctx, []).render(Event(topic=Topics.ESCALATED, source="t", incident_id=inc.id,
                                                  payload={"reason": "r"}))
    assert "Also failing because of this: storefront" in n.text


def test_names_must_be_unique_and_policy_is_checked(repo):
    with pytest.raises(ValueError, match="unique"):
        build(Fake("checkout"), repo, reasoner=RuleReasoner(), peers=[Service(Fake("checkout"), repo)])
    with pytest.raises(ValueError):
        CorrelationPolicy(hold_s=-1)
