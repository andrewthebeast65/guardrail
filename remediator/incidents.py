"""Incident store and state machine."""
from __future__ import annotations

import time
import uuid
from typing import Any, Literal

from pydantic import BaseModel, Field

State = Literal["open", "diagnosing", "reproducing", "fixing", "verifying", "awaiting_approval",
                "mitigating", "pr_opened", "mitigated", "escalated", "resolved"]


class Incident(BaseModel):
    id: str = Field(default_factory=lambda: "inc-" + uuid.uuid4().hex[:8])
    service: str
    kind: str
    signature: str
    severity: Literal["sev1", "sev2", "sev3"] = "sev3"
    state: State = "open"
    opened_at: float = Field(default_factory=time.time)
    context: dict[str, Any] = Field(default_factory=dict)
    timeline: list[dict[str, Any]] = Field(default_factory=list)
    fix_attempts: int = 0

    def note(self, what: str, **data: Any) -> None:
        self.timeline.append({"ts": time.time(), "what": what, **data})


# States where the platform has finished its own work on the incident.
TERMINAL = {"pr_opened", "mitigated", "escalated", "resolved"}
# A PR'd or escalated incident still owns its signature until the fix ships or a human closes it,
# so repeat anomalies are folded into it instead of opening duplicates.
CLOSED = {"mitigated", "resolved"}


class IncidentStore:
    def __init__(self):
        self._items: dict[str, Incident] = {}

    def add(self, inc: Incident) -> Incident:
        self._items[inc.id] = inc
        return inc

    def get(self, incident_id: str) -> Incident:
        return self._items[incident_id]

    def all(self) -> list[Incident]:
        return list(self._items.values())

    def open_with_signature(self, signature: str) -> Incident | None:
        return next((i for i in self._items.values()
                     if i.signature == signature and i.state not in CLOSED), None)

    def open_count(self) -> int:
        return sum(1 for i in self._items.values() if i.state not in TERMINAL)

    def transition(self, incident_id: str, state: State, **data: Any) -> Incident:
        inc = self._items[incident_id]
        inc.note(f"{inc.state} -> {state}", **data)
        inc.state = state
        return inc
