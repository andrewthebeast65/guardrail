"""Human approval gate. Nothing irreversible happens without a recorded human decision."""
from __future__ import annotations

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


class ApprovalError(Exception):
    pass


class ApprovalService:
    def __init__(self, bus: EventBus, policy: Policy, backend: StateBackend | None = None):
        self.bus = bus
        self.policy = policy
        self._backend = backend
        self._items: dict[str, ApprovalRequest] = {}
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
        self._items[req.id] = req
        self._save(req)
        await self.bus.publish(Event(topic=Topics.APPROVAL_REQUESTED, source=source, incident_id=incident_id,
                                     causation_id=causation_id, payload=req.model_dump()))
        return req

    def pending(self) -> list[ApprovalRequest]:
        self._expire()
        return [r for r in self._items.values() if r.status == "pending"]

    def for_incident(self, incident_id: str) -> list[ApprovalRequest]:
        """All requests for an incident, oldest first."""
        self._expire()
        return [r for r in self._items.values() if r.incident_id == incident_id]

    def get(self, approval_id: str) -> ApprovalRequest:
        return self._items[approval_id]

    async def decide(self, approval_id: str, approved: bool, approver: str, reason: str = "",
                     approver_is_bot: bool = False) -> ApprovalRequest:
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
        now = time.time()
        for r in self._items.values():
            if r.status == "pending" and now > r.expires_at:
                r.status = "expired"
                self._save(r)
