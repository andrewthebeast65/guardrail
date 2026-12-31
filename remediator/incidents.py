"""Incident store and state machine."""
from __future__ import annotations

import time
import uuid
from typing import Any, Literal

from pydantic import BaseModel, Field

from .state import INCIDENTS, StateBackend

State = Literal["open", "correlating", "linked", "diagnosing", "reproducing", "fixing", "verifying", "awaiting_approval",
                "mitigating", "canary", "pr_opened", "mitigated", "escalated", "resolved"]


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
# `linked` is another service's failure showing up here: the work happens on that service's incident.
TERMINAL = {"linked", "pr_opened", "mitigated", "escalated", "resolved"}
# A PR'd or escalated incident still owns its signature until the fix ships or a human closes it,
# so repeat anomalies are folded into it instead of opening duplicates.
CLOSED = {"mitigated", "resolved"}


class IncidentStore:
    """In-memory working set of incidents, written through to an optional durable backend.

    Every mutation must go through the store (`add`, `transition`, `note`, `update_context`,
    `save`) so the backend never lags behind what the agents see.
    """

    def __init__(self, backend: StateBackend | None = None):
        self._backend = backend
        self._items: dict[str, Incident] = {}
        if backend is not None:
            loaded = (Incident.model_validate_json(doc) for doc in backend.load(INCIDENTS).values())
            self._items = {i.id: i for i in sorted(loaded, key=lambda i: i.opened_at)}

    def save(self, inc: Incident) -> Incident:
        """Persist an incident after an in-place change."""
        if self._backend is not None:
            self._backend.put(INCIDENTS, inc.id, inc.model_dump_json())
        return inc

    def add(self, inc: Incident) -> Incident:
        self._items[inc.id] = inc
        return self.save(inc)

    def note(self, incident_id: str, what: str, **data: Any) -> Incident:
        inc = self._items[incident_id]
        inc.note(what, **data)
        return self.save(inc)

    def update_context(self, incident_id: str, **values: Any) -> Incident:
        inc = self._items[incident_id]
        inc.context.update(values)
        return self.save(inc)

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
        return self.save(inc)
