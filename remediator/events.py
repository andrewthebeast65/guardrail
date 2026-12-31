"""Event envelope, topics and the typed payloads agents exchange."""
from __future__ import annotations

import time
import uuid
from typing import Any, Literal

from pydantic import BaseModel, Field


class Topics:
    ANOMALY = "anomaly.detected"
    INCIDENT_OPENED = "incident.opened"
    CORRELATED = "incident.correlated"
    DIAGNOSIS = "diagnosis.completed"
    REPRO = "repro.completed"
    FIX_PROPOSED = "fix.proposed"
    FIX_REJECTED = "fix.rejected"
    FIX_VERIFIED = "fix.verified"
    APPROVAL_REQUESTED = "approval.requested"
    APPROVAL_REMINDER = "approval.reminder"
    APPROVAL_DECIDED = "approval.decided"
    PR_OPENED = "pr.opened"
    ACTION_EXECUTED = "action.executed"
    CANARY_COMPLETED = "canary.completed"
    POLICY_VIOLATION = "policy.violation"
    ESCALATED = "incident.escalated"
    RESOLVED = "incident.resolved"
    DEAD_LETTER = "bus.dead_letter"


class Event(BaseModel):
    topic: str
    source: str
    incident_id: str | None = None
    causation_id: str | None = None
    event_id: str = Field(default_factory=lambda: uuid.uuid4().hex[:12])
    ts: float = Field(default_factory=time.time)
    payload: dict[str, Any] = Field(default_factory=dict)


# ---- payloads produced by the reasoner (also used as Claude structured-output schemas) ----

class Diagnosis(BaseModel):
    category: Literal["code_bug", "latency", "bad_deploy", "infra", "unknown"]
    summary: str = Field(description="One sentence for the on-call engineer.")
    root_cause: str = Field(description="Most likely root cause, citing file:line when known.")
    suspected_files: list[str] = Field(description="Repo-relative paths of files likely involved.")
    confidence: float = Field(description="0.0 to 1.0")
    recommended_action: Literal["code_fix", "rollback", "escalate"]
    repro_test: str | None = Field(
        default=None,
        description="Complete pytest file that FAILS on the current code because of this bug. "
                    "Required when recommended_action is code_fix.")


class FileEdit(BaseModel):
    path: str = Field(description="Repo-relative path.")
    search: str = Field(description="Exact existing text to replace; must occur exactly once. "
                                    "Empty string means create a new file.")
    replace: str = Field(description="Replacement text.")


class Patch(BaseModel):
    summary: str = Field(description="Commit-style summary of the change.")
    rationale: str = Field(description="Why this fixes the root cause without side effects.")
    edits: list[FileEdit]
