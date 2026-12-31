"""Startup recovery: re-drive incidents that a restart left stuck mid-pipeline.

The stores persist every incident, but a stage's work can still be lost: with the in-memory bus
every queued event dies with the process, and even with Redis a crash between saving a state
change and publishing the next event leaves an incident in, say, `fixing` with nothing on the bus
to move it on. On start, `resume_incidents` looks at every incident that is not terminal and does
not have events still held by the bus, and publishes the one event that re-runs its current stage.

Re-driving is deliberately conservative:
- Stages that only compute (diagnose, reproduce, fix, verify) are re-run. They are sandboxed and
  idempotent, and a re-run fix still counts against `max_fix_attempts`.
- An approval request is never re-filed while one is pending, and an approved action is never
  executed a second time: if a decision was recorded but its action did not finish (PR or
  rollback interrupted), the incident is escalated for a human to check, because the action may
  already have partly happened.
- A rollback that finished and was under canary observation is observed again from the start;
  that only reads metrics.
- An incident held for correlation is left to the correlation agent's timer, and one of a service that
  is no longer monitored is escalated.
- Each incident can be resumed at most `recovery.max_resumes` times, so a stage that crashes the
  process cannot restart-loop forever; past that it is escalated.
"""
from __future__ import annotations

import logging
from dataclasses import dataclass

from .agents.base import Context
from .events import Event, Topics
from .incidents import TERMINAL, Incident

log = logging.getLogger(__name__)
SOURCE = "recovery"


@dataclass
class Resume:
    incident_id: str
    state: str
    action: str  # "redrive:<topic>", "escalate", or "wait"
    reason: str = ""


def _plan(ctx: Context, inc: Incident) -> tuple[str, dict] | str | None:
    """The (topic, payload) that re-runs the incident's current stage, an escalation reason, or None to wait."""
    c = inc.context
    redo_diagnosis = (Topics.INCIDENT_OPENED, inc.model_dump())
    redo_repro = (Topics.DIAGNOSIS, c["diagnosis"]) if "diagnosis" in c else redo_diagnosis
    redo_fix = ((Topics.REPRO, {"reproduced": True, "test_path": c["repro_test_path"],
                                "output": c.get("repro_output", ""), "returncode": c.get("repro_returncode"),
                                "resumed": True})
                if "repro_test_path" in c else redo_repro)

    if inc.state in ("open", "diagnosing"):
        return redo_diagnosis
    if inc.state == "reproducing":
        return redo_repro
    if inc.state == "fixing":
        return redo_fix
    if inc.state == "verifying":
        if "proposed_patch" in c:
            return Topics.FIX_PROPOSED, {"patch": c["proposed_patch"], "attempt": inc.fix_attempts,
                                         "resumed": True}
        return redo_fix
    if inc.state == "awaiting_approval":
        reqs = ctx.approvals.for_incident(inc.id)
        if not reqs:  # stopped between the gate's state change and filing the request
            if "diff" in c and "patch" in c:
                return Topics.FIX_VERIFIED, {"patch": c["patch"], "diff": c["diff"],
                                             "test_output": c.get("test_output", ""), "resumed": True}
            return redo_repro if c.get("diagnosis", {}).get("recommended_action") == "rollback" else \
                "awaiting approval but no approval request was recorded"
        last = reqs[-1]
        if last.status == "pending":
            return None
        if last.status == "expired":
            return f"approval {last.id} expired before a decision"
        return (f"approval {last.id} was {last.status} by {last.decided_by} but its {last.action} did not "
                f"finish before the restart; check whether it partly ran")
    if inc.state == "mitigating":
        return "restart during rollback execution; verify the service version and health by hand"
    return f"unknown non-terminal state {inc.state!r}"


async def resume_incidents(ctx: Context, in_flight: set[str] | None = None) -> list[Resume]:
    """Re-drive or escalate every non-terminal incident that the bus is not already re-delivering."""
    in_flight = in_flight or set()
    max_resumes = ctx.policy.policy.recovery.max_resumes
    out: list[Resume] = []
    for inc in ctx.incidents.all():
        if inc.state in TERMINAL:
            continue
        if inc.id in in_flight:
            out.append(Resume(inc.id, inc.state, "wait", "bus is re-delivering its events"))
            continue
        if not ctx.monitors(inc.service):
            out.append(await _escalate(ctx, inc, f"service {inc.service!r} is no longer monitored"))
            continue
        if inc.state == "correlating":
            # The correlation agent works from the stored deadline, also one that has passed meanwhile.
            out.append(Resume(inc.id, inc.state, "wait", "correlation is decided by its timer"))
            continue
        if inc.state == "canary":
            # The rollback is done and only being observed; the canary agent starts that over itself.
            out.append(Resume(inc.id, inc.state, "wait", "canary observation starts over"))
            continue
        plan = _plan(ctx, inc)
        if plan is None:
            out.append(Resume(inc.id, inc.state, "wait", "approval pending"))
            continue
        resumes = int(inc.context.get("resumes", 0))
        if isinstance(plan, tuple) and resumes >= max_resumes:
            plan = f"still stuck in {inc.state} after {resumes} automatic resumes"
        if isinstance(plan, str):
            out.append(await _escalate(ctx, inc, plan))
            continue
        topic, payload = plan
        ctx.incidents.update_context(inc.id, resumes=resumes + 1)
        ctx.incidents.note(inc.id, "resumed after restart", stage=inc.state, redrive=topic, attempt=resumes + 1)
        await ctx.bus.publish(Event(topic=topic, source=SOURCE, incident_id=inc.id, payload=payload))
        out.append(Resume(inc.id, inc.state, f"redrive:{topic}"))
    for r in out:
        if r.action != "wait":
            log.warning("recovery: %s (%s) -> %s %s", r.incident_id, r.state, r.action, r.reason)
    return out


async def _escalate(ctx: Context, inc: Incident, reason: str) -> Resume:
    state = inc.state
    ctx.incidents.transition(inc.id, "escalated", reason=f"recovery: {reason}")
    await ctx.bus.publish(Event(topic=Topics.ESCALATED, source=SOURCE, incident_id=inc.id,
                                payload={"reason": f"recovery: {reason}"}))
    return Resume(inc.id, state, "escalate", reason)
