"""Tells humans about approval requests, reminders and escalations. Informs only; never decides or acts."""
from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Sequence

from ..events import Event, Topics
from ..notify import Channel, DeliveryError, Notification
from .base import Agent

log = logging.getLogger(__name__)


class NotifierAgent(Agent):
    """Sends each event to every channel, independently: one dead channel does not affect another.

    A delivery that keeps failing is recorded in the audit log and on the incident timeline, and
    then dropped. It never fails the incident: the request can still be decided through the control plane.
    """
    name = "notifier"
    subscriptions = (Topics.APPROVAL_REQUESTED, Topics.APPROVAL_REMINDER, Topics.ESCALATED)
    observer = True

    def __init__(self, ctx, channels: Sequence[Channel], control_url: str | None = None,
                 max_attempts: int = 4, backoff_s: float = 1.0, max_wait_s: float = 30.0,
                 max_age_s: float = 3600.0):
        super().__init__(ctx)
        self.channels = list(channels)
        self.control_url = control_url.rstrip("/") if control_url else None
        self.max_attempts = max_attempts
        self.backoff_s = backoff_s
        self.max_wait_s = max_wait_s
        self.max_age_s = max_age_s

    async def handle(self, event: Event) -> None:
        stale = self._stale(event)
        if stale:
            self.ctx.bus.audit.write("notification", event_id=event.event_id, incident_id=event.incident_id,
                                     status="skipped", reason=stale)
            return
        n = self.render(event)
        await asyncio.gather(*(self._deliver(c, n) for c in self.channels))

    def _stale(self, event: Event) -> str | None:
        """Why this event is no longer worth a message, or None.

        On Redis a new consumer group reads its streams from the beginning, so the first start with
        notifications turned on replays old events, and a restart re-delivers unacked ones.
        """
        if event.topic in (Topics.APPROVAL_REQUESTED, Topics.APPROVAL_REMINDER):
            req = next((r for r in self.ctx.approvals.for_incident(event.incident_id)
                        if r.id == event.payload["id"]), None)
            if req is None:
                return "approval request is unknown"
            return None if req.status == "pending" else f"approval is already {req.status}"
        age = time.time() - event.ts
        return f"event is {age:.0f}s old" if age > self.max_age_s else None

    def render(self, event: Event) -> Notification:
        p = event.payload
        try:
            inc = self.ctx.incidents.get(event.incident_id)
        except KeyError:
            inc = None
        common = {"id": event.event_id, "ts": event.ts, "incident_id": event.incident_id,
                  "service": inc.service if inc else None, "severity": inc.severity if inc else None,
                  "incident_url": (f"{self.control_url}/#/incidents/{event.incident_id}"
                                   if self.control_url and inc else None)}
        where = f"{inc.service} {inc.kind.replace('_', ' ')}" if inc else str(event.incident_id)
        cause = (inc.context.get("diagnosis") or {}).get("summary") if inc else None
        affected = sorted({a["service"] for a in inc.context.get("affected", [])}) if inc else []
        also = f"\nAlso failing because of this: {', '.join(affected)}" if affected else ""
        if event.topic in (Topics.APPROVAL_REQUESTED, Topics.APPROVAL_REMINDER):
            reminder = event.topic == Topics.APPROVAL_REMINDER
            title = f"{p['action']} for {where}"
            left = max(1, round((p["expires_at"] - time.time()) / 60))
            # Curated on purpose: test output and captured requests stay on the control plane.
            return Notification(
                kind="approval_reminder" if reminder else "approval_requested",
                title=(f"Reminder, {left} min left to decide: {title}" if reminder
                       else f"Approval needed: {title}"),
                text=p["summary"] + (f"\nDiagnosis: {cause}" if cause else "") + also,
                approval_id=p["id"], action=p["action"], expires_at=p["expires_at"],
                diff=p["details"].get("diff"),
                decision_url=f"{self.control_url}/approvals/{p['id']}/decision" if self.control_url else None,
                **common)
        return Notification(kind="incident_escalated", title=f"Needs a human: {where}",
                            text=f"Reason: {p['reason']}" + (f"\nDiagnosis: {cause}" if cause else "") + also,
                            **common)

    async def _deliver(self, channel: Channel, n: Notification) -> None:
        attempt = 0
        while True:
            attempt += 1
            try:
                await self.blocking(channel.send, n)
            except DeliveryError as exc:
                error, retryable, retry_after = str(exc), exc.retryable, exc.retry_after_s
            except Exception as exc:  # a broken channel must not stop the others or dead-letter the event
                error, retryable, retry_after = type(exc).__name__, False, None
            else:
                self._record(channel, n, "sent", attempt)
                return
            if not retryable or attempt >= self.max_attempts:
                log.error("notification %s via %s failed after %d attempt(s): %s", n.id, channel.name, attempt, error)
                self._record(channel, n, "failed", attempt, error=error)
                return
            wait = self.backoff_s * 2 ** (attempt - 1) if retry_after is None else retry_after
            await asyncio.sleep(min(wait, self.max_wait_s))

    def _record(self, channel: Channel, n: Notification, status: str, attempts: int, **extra) -> None:
        self.ctx.bus.audit.write("notification", event_id=n.id, incident_id=n.incident_id, notification=n.kind,
                                 channel=channel.name, status=status, attempts=attempts, **extra)
        if status == "failed":
            try:
                self.ctx.incidents.note(n.incident_id, "notification failed", channel=channel.name,
                                        notification=n.kind, **extra)
            except KeyError:
                pass  # incident not in this store; the audit entry above is the record
