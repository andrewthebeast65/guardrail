"""Human approval gate. Nothing irreversible happens without a recorded human decision."""
from __future__ import annotations

import threading
import time
import uuid
from typing import Any, Literal

from pydantic import BaseModel, Field

from .bus import EventBus
from .events import Event, Topics
from .policy import Policy
from .state import APPROVALS, StateBackend


class ApprovalRequest(BaseModel):
    id: str = Field(default_factory=lambda: "apr-" + uuid.uuid4().hex[:8])
    incident_id: str
    action: str
    summary: str
    details: dict[str, Any] = Field(default_factory=dict)
    created_at: float = Field(default_factory=time.time)
    expires_at: float
    status: Literal["pending", "approved", "denied", "expired"] = "pending"
    decided_by: str | None = None
    reason: str | None = None
    reminded_at: float | None = None


class ApprovalError(Exception):
    pass


class ApprovalService:
    def __init__(self, bus: EventBus, policy: Policy, backend: StateBackend | None = None):
        self.bus = bus
        self.policy = policy
        self._backend = backend
        self._items: dict[str, ApprovalRequest] = {}
        # The control plane may serve from another thread. Without the lock a decision made at the
        # deadline could be both approved and expired.
        self._lock = threading.RLock()
        if backend is not None:
            loaded = (ApprovalRequest.model_validate_json(d) for d in backend.load(APPROVALS).values())
            self._items = {r.id: r for r in sorted(loaded, key=lambda r: r.created_at)}

    def _save(self, req: ApprovalRequest) -> None:
        if self._backend is not None:
            self._backend.put(APPROVALS, req.id, req.model_dump_json())

    async def request(self, incident_id: str, action: str, summary: str, details: dict, source: str,
                      causation_id: str | None = None) -> ApprovalRequest:
        req = ApprovalRequest(incident_id=incident_id, action=action, summary=summary, details=details,
                              expires_at=time.time() + self.policy.approval_timeout_s)
        with self._lock:
            self._items[req.id] = req
            self._save(req)
        await self.bus.publish(Event(topic=Topics.APPROVAL_REQUESTED, source=source, incident_id=incident_id,
                                     causation_id=causation_id, payload=req.model_dump()))
        return req

    def pending(self) -> list[ApprovalRequest]:
        with self._lock:
            self._expire()
            return [r for r in self._items.values() if r.status == "pending"]

    def for_incident(self, incident_id: str) -> list[ApprovalRequest]:
        """All requests for an incident, oldest first."""
        with self._lock:
            self._expire()
            return [r for r in self._items.values() if r.incident_id == incident_id]

    def reminders_due(self) -> list[ApprovalRequest]:
        """Pending requests close to expiry that nobody has been reminded of yet.

        The lead time is the policy's `approval_reminder_s`, but at most half the request's
        lifetime, so a short timeout does not send the reminder together with the request.
        """
        lead = self.policy.approval_reminder_s
        if not lead:
            return []
        now = time.time()
        return [r for r in self.pending() if r.reminded_at is None
                and now >= r.expires_at - min(lead, (r.expires_at - r.created_at) / 2)]

    async def remind(self, req: ApprovalRequest, source: str) -> None:
        """Publish a reminder. Marked as sent only afterwards, so a failed publish is tried again."""
        await self.bus.publish(Event(topic=Topics.APPROVAL_REMINDER, source=source,
                                     incident_id=req.incident_id, payload=req.model_dump()))
        with self._lock:
            req.reminded_at = time.time()
            self._save(req)

    def get(self, approval_id: str) -> ApprovalRequest:
        return self._items[approval_id]

    async def decide(self, approval_id: str, approved: bool, approver: str, reason: str = "",
                     approver_is_bot: bool = False) -> ApprovalRequest:
        with self._lock:
            self._expire()
            req = self._items.get(approval_id)
            if req is None:
                raise ApprovalError(f"no approval {approval_id}")
            if req.status != "pending":
                raise ApprovalError(f"approval {approval_id} is {req.status}")
            if approver_is_bot and not self.policy.allow_bot_approvers:
                raise ApprovalError("policy requires a human approver")
            req.status = "approved" if approved else "denied"
            req.decided_by, req.reason = approver, reason
            self._save(req)
        self.bus.audit.write("approval", id=req.id, action=req.action, status=req.status,
                             by=approver, bot=approver_is_bot, reason=reason)
        await self.bus.publish(Event(topic=Topics.APPROVAL_DECIDED, source="approval-gate",
                                     incident_id=req.incident_id, payload=req.model_dump()))
        return req

    def _expire(self) -> None:
        """Call with the lock held."""
        now = time.time()
        for r in self._items.values():
            if r.status == "pending" and now > r.expires_at:
                r.status = "expired"
                self._save(r)
                self.bus.audit.write("approval", id=r.id, action=r.action, status=r.status)
