"""Outbound notifications: tell humans when the platform needs them.

A `Notification` is a small, curated summary of an event (an approval request, a
reminder about one, or an escalation).
A `Channel` delivers it: `SlackChannel` posts Block Kit to a Slack incoming webhook, and
`WebhookChannel` posts signed JSON to any other endpoint. `agents/notifier.py` decides what to
send and handles retries.

Notifications only inform. No message carries a link that approves something when it is opened
(link previews and mail scanners open links); a decision is always a POST to the control plane.

Webhook URLs are credentials, so they come from the environment (see `channels_from_env`) and
never appear in errors, logs or the audit trail.
"""
from __future__ import annotations

import hashlib
import hmac
import http.client
import json
import os
import re
import time
import urllib.error
import urllib.parse
import urllib.request
from abc import ABC, abstractmethod
from collections.abc import Mapping
from typing import Any, Literal

from pydantic import BaseModel, Field

SLACK_URL_ENV = "REMEDIATOR_SLACK_WEBHOOK_URL"
WEBHOOK_URL_ENV = "REMEDIATOR_WEBHOOK_URL"
WEBHOOK_SECRET_ENV = "REMEDIATOR_WEBHOOK_SECRET"

# Slack rejects the whole message when a block is over its limit (header 150, section 3000), and
# escaping can grow text up to fivefold, so text is cut after escaping.
SLACK_HEADER_MAX = 150
SLACK_SECTION_MAX = 3000


class Notification(BaseModel):
    """What a human needs to know. `id` is the bus event id, so receivers can drop duplicates."""
    id: str
    kind: Literal["approval_requested", "approval_reminder", "incident_escalated"]
    ts: float = Field(default_factory=time.time)
    title: str
    text: str
    incident_id: str | None = None
    service: str | None = None
    severity: str | None = None
    approval_id: str | None = None
    action: str | None = None
    expires_at: float | None = None
    diff: str | None = None
    incident_url: str | None = None
    decision_url: str | None = None


class DeliveryError(Exception):
    """A failed delivery. `retryable` is False when trying again cannot help (bad URL, bad payload)."""

    def __init__(self, message: str, retryable: bool, retry_after_s: float | None = None):
        super().__init__(message)
        self.retryable = retryable
        self.retry_after_s = retry_after_s


class Channel(ABC):
    name: str

    @abstractmethod
    def send(self, n: Notification) -> None:
        """Deliver once, blocking. Raises `DeliveryError`."""


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    """urllib would follow a 302 as a GET without the body and report success for a lost message."""

    def redirect_request(self, *args, **kwargs):
        return None


class _HttpChannel(Channel):
    def __init__(self, url: str, timeout_s: float = 10.0):
        parts = urllib.parse.urlsplit(url)
        if parts.scheme not in ("http", "https") or not parts.hostname or re.search(r"[\s\x00-\x1f\x7f]", url):
            raise ValueError(f"{type(self).__name__}: webhook URL must be a valid http(s) URL")  # not echoed
        self._url = url
        self.timeout_s = timeout_s
        self._opener = urllib.request.build_opener(_NoRedirect)

    def _post(self, body: bytes, headers: dict[str, str]) -> None:
        req = urllib.request.Request(self._url, data=body, method="POST",
                                     headers={"content-type": "application/json",
                                              "user-agent": "remediator", **headers})
        try:
            with self._opener.open(req, timeout=self.timeout_s):
                return
        except urllib.error.HTTPError as exc:
            with exc:
                retryable = exc.code in (408, 429) or exc.code >= 500
                raise DeliveryError(f"HTTP {exc.code}", retryable,
                                    _retry_after(exc.headers.get("Retry-After"))) from None
        except urllib.error.URLError as exc:
            raise DeliveryError(f"unreachable ({type(exc.reason).__name__})", retryable=True) from None
        except (OSError, http.client.HTTPException) as exc:  # timed out or dropped mid-response
            raise DeliveryError(f"connection failed ({type(exc).__name__})", retryable=True) from None


def _retry_after(value: str | None) -> float | None:
    """Seconds form only; the HTTP-date form falls back to normal backoff."""
    return float(value) if value and value.strip().isdecimal() else None


# ---- generic webhook ----

def sign(secret: str, timestamp: str, body: bytes) -> str:
    mac = hmac.new(secret.encode(), timestamp.encode() + b"." + body, hashlib.sha256)
    return "sha256=" + mac.hexdigest()


def verify_signature(secret: str, timestamp: str, body: bytes, signature: str,
                     tolerance_s: float = 300, now: float | None = None) -> bool:
    """For receivers: True if the request came from this platform and is not an old one replayed."""
    try:
        age = abs((time.time() if now is None else now) - int(timestamp))
    except ValueError:
        return False
    return age <= tolerance_s and hmac.compare_digest(sign(secret, timestamp, body).encode(), signature.encode())


class WebhookChannel(_HttpChannel):
    """POSTs the notification as JSON. With a secret, the timestamp and body are signed (HMAC-SHA256)."""
    name = "webhook"

    def __init__(self, url: str, secret: str | None = None, timeout_s: float = 10.0):
        super().__init__(url, timeout_s)
        self._secret = secret

    def send(self, n: Notification) -> None:
        body = n.model_dump_json(exclude_none=True).encode()
        headers = {"x-remediator-event": n.kind, "x-remediator-delivery": n.id}
        if self._secret:
            ts = str(int(time.time()))
            headers |= {"x-remediator-timestamp": ts, "x-remediator-signature": sign(self._secret, ts, body)}
        self._post(body, headers)


# ---- Slack ----

def _escape(text: str) -> str:
    """Slack's three control characters. Error text is untrusted: `<!channel>` must not page anyone."""
    return text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def _cut(text: str, limit: int, marker: str = "…") -> str:
    """Cut already-escaped text to `limit` without leaving half an entity such as `&am`."""
    if len(text) <= limit:
        return text
    return re.sub(r"&[a-z]{0,3}$", "", text[:limit - len(marker)]) + marker


def _code_block(text: str) -> str:
    # A zero-width space keeps backticks in a diff from closing the block early.
    inner = _escape(text.replace("```", "`\u200b`\u200b`").rstrip("\n"))
    return "```\n" + _cut(inner, SLACK_SECTION_MAX - 8, "\n… (truncated)") + "\n```"


def slack_message(n: Notification) -> dict[str, Any]:
    def section(text: str) -> dict:
        return {"type": "section", "text": {"type": "mrkdwn", "text": text}}

    title = " ".join(n.title.split())
    facts = [("Incident", n.incident_id), ("Service", n.service), ("Severity", n.severity),
             ("Action", n.action), ("Approval", n.approval_id)]
    blocks: list[dict] = [
        {"type": "header", "text": {"type": "plain_text", "text": _cut(title, SLACK_HEADER_MAX)}},
        section(_cut(_escape(n.text), SLACK_SECTION_MAX)),
    ]
    fields = [{"type": "mrkdwn", "text": f"*{k}*\n{_cut(_escape(v), 1900)}"} for k, v in facts if v]
    if fields:
        blocks.append({"type": "section", "fields": fields})
    if n.diff:
        blocks.append(section(_code_block(n.diff)))
    if n.decision_url:
        body = '{"approved": true, "approver": "<you>"}'
        blocks.append(section("Review, then approve (or send `false` to deny):\n" + _code_block(
            f"curl -X POST {n.decision_url} -H 'content-type: application/json' -d '{body}'")))
    if n.expires_at:
        at = int(n.expires_at)
        fallback = time.strftime("%Y-%m-%d %H:%M UTC", time.gmtime(at))
        blocks.append({"type": "context", "elements": [
            {"type": "mrkdwn", "text": f"Expires <!date^{at}^{{date_short_pretty}} {{time}}|{fallback}>"}]})
    if n.incident_url:
        blocks.append({"type": "context", "elements": [
            {"type": "mrkdwn", "text": f"Details: {_escape(n.incident_url)}"}]})
    # `text` is what phone notifications and screen readers show.
    return {"text": _cut(_escape(title), SLACK_SECTION_MAX), "blocks": blocks}


class SlackChannel(_HttpChannel):
    """Posts to a Slack incoming webhook."""
    name = "slack"

    def send(self, n: Notification) -> None:
        self._post(json.dumps(slack_message(n)).encode(), {})


def channels_from_env(env: Mapping[str, str] | None = None) -> list[Channel]:
    """The channels configured in the environment; none set means notifications are off."""
    env = os.environ if env is None else env
    out: list[Channel] = []
    if url := env.get(SLACK_URL_ENV):
        out.append(SlackChannel(url))
    if url := env.get(WEBHOOK_URL_ENV):
        out.append(WebhookChannel(url, env.get(WEBHOOK_SECRET_ENV) or None))
    return out
