"""Notifier: message content, delivery and retries, and that it never affects the pipeline."""
import asyncio
import json
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from remediator.agents.monitor import Thresholds
from remediator.agents.notifier import NotifierAgent
from remediator.bus import InMemoryBus
from remediator.events import Event, Topics
from remediator.incidents import Incident
from remediator.notify import (SLACK_SECTION_MAX, Channel, DeliveryError, Notification, SlackChannel,
                               WebhookChannel, channels_from_env, slack_message, verify_signature)
from remediator.orchestrator import build
from remediator.policy import Policy
from remediator.reasoner import RuleReasoner
from remediator.service_client import TestClientServiceClient


class Receiver:
    """A local webhook endpoint. `replies` are (status, headers) served in order, then 200s."""

    def __init__(self):
        self.requests: list[tuple[str, dict, bytes]] = []
        self.replies: list[tuple[int, dict]] = []
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                body = self.rfile.read(int(self.headers["content-length"]))
                outer.requests.append((self.path, {k.lower(): v for k, v in self.headers.items()}, body))
                status, headers = outer.replies.pop(0) if outer.replies else (200, {})
                self.send_response(status)
                for k, v in headers.items():
                    self.send_header(k, v)
                self.send_header("content-length", "0")
                self.end_headers()

            def log_message(self, *args):
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_port}"
        threading.Thread(target=self.server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True).start()


@pytest.fixture
def receiver(monkeypatch):
    monkeypatch.setenv("no_proxy", "127.0.0.1")
    r = Receiver()
    yield r
    r.server.shutdown()
    r.server.server_close()


class FakeChannel(Channel):
    def __init__(self, name="fake", errors=()):
        self.name = name
        self.errors = list(errors)
        self.sent: list[Notification] = []
        self.calls = 0

    def send(self, n):
        self.calls += 1
        if self.errors:
            raise self.errors.pop(0)
        self.sent.append(n)


def platform(repo, service, channels, **policy_kw):
    p = build(TestClientServiceClient(service), repo, policy=Policy(**policy_kw), reasoner=RuleReasoner(),
              thresholds=Thresholds(min_requests=5, cooldown_s=0), notify=channels,
              control_url="http://cp.example:8100/")
    for a in p.agents:
        if a.name == "notifier":
            a.backoff_s = 0.001
    return p


def notifier(p) -> NotifierAgent:
    return next(a for a in p.agents if a.name == "notifier")


def deliveries(p):
    return [e for e in p.ctx.bus.audit.entries if e["kind"] == "notification"]


def note(**kw):
    return Notification(**{"id": "ev1", "kind": "incident_escalated", "title": "t", "text": "x", **kw})


# ---- through the pipeline ----

def test_approval_request_then_escalation_reach_a_real_endpoint(repo, service, receiver):
    async def run():
        p = platform(repo, service, [SlackChannel(receiver.url + "/slack"),
                                     WebhookChannel(receiver.url + "/hook", secret="s3cret")])
        await p.start(poll=False)
        for _ in range(6):
            service.post("/checkout", json={"items": [{"sku": "a", "price_cents": 100, "qty": 1}],
                                            "coupon": "WINTER25"})
        await p.monitor.check_once()
        await p.ctx.bus.drain()
        [apr] = p.ctx.approvals.pending()
        await p.ctx.approvals.decide(apr.id, False, "alice", "want a different fix")
        await p.ctx.bus.drain()
        await p.stop()
        return p, apr

    p, apr = asyncio.run(run())
    hooks = [(h, b) for path, h, b in receiver.requests if path == "/hook"]
    asked, escalated = (json.loads(b) for _, b in hooks)
    assert asked["kind"] == "approval_requested" and asked["approval_id"] == apr.id
    assert asked["severity"] == "sev1" and asked["service"] == "checkout"
    assert "+    if code not in COUPONS:" in asked["diff"]
    assert asked["incident_url"] == f"http://cp.example:8100/#/incidents/{apr.incident_id}"  # the web UI
    assert asked["decision_url"] == f"http://cp.example:8100/approvals/{apr.id}/decision"
    assert "test_output" not in asked
    assert escalated["kind"] == "incident_escalated" and "want a different fix" in escalated["text"]
    for headers, body in hooks:
        assert verify_signature("s3cret", headers["x-remediator-timestamp"], body, headers["x-remediator-signature"])
        assert headers["x-remediator-delivery"] == json.loads(body)["id"]
    slack = [json.loads(b) for path, _, b in receiver.requests if path == "/slack"]
    assert [m["text"].split(":")[0] for m in slack] == ["Approval needed", "Needs a human"]
    assert [d["status"] for d in deliveries(p)] == ["sent"] * 4


def test_no_channels_means_no_notifier(repo, service):
    assert "notifier" not in [a.name for a in platform(repo, service, []).agents]


# ---- delivery ----

def escalate(p, incident=True, **event_kw):
    inc = Incident(service="checkout", kind="error_spike", signature="s", state="escalated")
    if incident:
        p.ctx.incidents.add(inc)
    asyncio.run(notifier(p).handle(Event(topic=Topics.ESCALATED, source="t", incident_id=inc.id,
                                         payload={"reason": "why"}, **event_kw)))
    return inc


def test_transient_failures_are_retried(repo, service, receiver):
    receiver.replies = [(500, {}), (429, {"Retry-After": "0"})]
    p = platform(repo, service, [SlackChannel(receiver.url)])
    inc = escalate(p)
    assert len(receiver.requests) == 3
    [d] = deliveries(p)
    assert (d["status"], d["attempts"]) == ("sent", 3)
    assert not inc.timeline


def test_retry_waits_as_long_as_the_receiver_asks_up_to_a_cap(repo, service, monkeypatch):
    waits = []

    async def sleep(s):
        waits.append(s)

    p = platform(repo, service, [FakeChannel(errors=[DeliveryError("HTTP 429", True, 7),
                                                     DeliveryError("HTTP 429", True, 9999),
                                                     DeliveryError("HTTP 500", True)])])
    monkeypatch.setattr("remediator.agents.notifier.asyncio.sleep", sleep)
    notifier(p).backoff_s = 1.0
    escalate(p)
    assert waits == [7, 30.0, 4.0]


@pytest.mark.parametrize("reply", [(404, {}), (302, {"Location": "/elsewhere"})])
def test_permanent_failure_is_recorded_once_without_the_url(repo, service, receiver, reply):
    receiver.replies = [reply]
    p = platform(repo, service, [SlackChannel(receiver.url + "/services/T0/B0/TOKEN")])
    inc = escalate(p)
    assert len(receiver.requests) == 1
    [d] = deliveries(p)
    assert (d["status"], d["error"]) == ("failed", f"HTTP {reply[0]}")
    assert inc.timeline[-1]["what"] == "notification failed"
    assert "TOKEN" not in json.dumps([d, inc.timeline])


def test_one_broken_channel_does_not_affect_another(repo, service):
    good = FakeChannel("good")
    dead = FakeChannel("dead", [DeliveryError("unreachable", True)] * 10)
    buggy = FakeChannel("buggy", [RuntimeError("bug")])
    p = platform(repo, service, [dead, buggy, good])
    escalate(p)
    assert len(good.sent) == 1 and dead.calls == 4 and buggy.calls == 1
    assert {d["channel"]: d["status"] for d in deliveries(p)} == {"good": "sent", "dead": "failed", "buggy": "failed"}


def test_unreachable_endpoint_is_retryable(receiver):
    receiver.server.shutdown()
    receiver.server.server_close()
    with pytest.raises(DeliveryError) as e:
        SlackChannel(receiver.url, timeout_s=1).send(note())
    assert e.value.retryable and receiver.url not in str(e.value)


# ---- replayed events ----

def test_old_escalations_and_decided_approvals_are_not_announced(repo, service):
    ch = FakeChannel()
    p = platform(repo, service, [ch])
    escalate(p, ts=time.time() - 7200)

    async def decided():
        inc = p.ctx.incidents.add(Incident(service="checkout", kind="error_spike", signature="z"))
        req = await p.ctx.approvals.request(inc.id, "open_pr", "s", {}, "gate")
        ev = Event(topic=Topics.APPROVAL_REQUESTED, source="gate", incident_id=inc.id, payload=req.model_dump())
        await p.ctx.approvals.decide(req.id, True, "alice")
        await notifier(p).handle(ev)

    asyncio.run(decided())
    assert not ch.sent
    assert [d["status"] for d in deliveries(p)] == ["skipped", "skipped"]


def test_unsent_notifications_do_not_hide_a_stuck_incident_from_recovery():
    async def run():
        bus = InMemoryBus()
        bus.subscribe("t", "notifier", None, observer=True)
        await bus.publish(Event(topic="t", source="x", incident_id="inc-1"))
        assert await bus.in_flight_incidents() == set()
        bus.subscribe("t", "worker", None)
        await bus.publish(Event(topic="t", source="x", incident_id="inc-2"))
        assert await bus.in_flight_incidents() == {"inc-2"}

    asyncio.run(run())


# ---- rendering ----

def test_slack_message_escapes_untrusted_text_and_stays_within_limits():
    m = slack_message(note(title="boom\n" + "&" * 400, text="<!channel> " + "<" * 5000, incident_id="inc-1",
                           diff="+```\n+<!here>\n" + "&" * 5000, expires_at=1_800_000_000.5))
    raw = json.dumps(m)
    assert "<!channel>" not in raw and "<!here>" not in raw
    header, body, _, diff, expiry = m["blocks"]
    assert len(header["text"]["text"]) <= 150 and "\n" not in header["text"]["text"]
    for b in (body, diff):
        assert len(b["text"]["text"]) <= SLACK_SECTION_MAX
    assert body["text"]["text"].endswith("&lt;…")  # no half entity at the cut
    assert diff["text"]["text"].count("```") == 2 and "(truncated)" in diff["text"]["text"]
    assert "<!date^1800000000^" in expiry["elements"][0]["text"]


def test_signature_rejects_tampering_and_replay():
    from remediator.notify import sign
    sig = sign("k", "1000", b"{}")
    assert verify_signature("k", "1000", b"{}", sig, now=1100)
    assert not verify_signature("k", "1000", b"{ }", sig, now=1100)
    assert not verify_signature("other", "1000", b"{}", sig, now=1100)
    assert not verify_signature("k", "1000", b"{}", sig, now=2000)
    assert not verify_signature("k", "soon", b"{}", sig)


# ---- configuration ----

def test_channels_from_env():
    assert channels_from_env({}) == []
    env = {"REMEDIATOR_SLACK_WEBHOOK_URL": "https://hooks.slack.example/x",
           "REMEDIATOR_WEBHOOK_URL": "https://ops.example/hook"}
    assert [c.name for c in channels_from_env(env)] == ["slack", "webhook"]


@pytest.mark.parametrize("url", ["file:///etc/passwd", "hooks.slack.com/SECRET", "https://", "https://h/SECRET\n"])
def test_bad_webhook_url_is_rejected_without_echoing_it(url):
    with pytest.raises(ValueError) as e:
        SlackChannel(url)
    assert "SECRET" not in str(e.value)
