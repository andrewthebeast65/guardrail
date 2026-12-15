"""Turns verified fixes and rollback recommendations into policy-checked approval requests."""
from __future__ import annotations

from ..events import Diagnosis, Event, Topics
from .base import Agent


class GateAgent(Agent):
    name = "gate"
    subscriptions = (Topics.FIX_VERIFIED, Topics.DIAGNOSIS)

    async def handle(self, event: Event) -> None:
        inc = self.ctx.incidents.get(event.incident_id)
        if event.topic == Topics.FIX_VERIFIED:
            action = "open_pr"
            summary = inc.context["patch"]["summary"]
            details = {"diff": event.payload["diff"], "test_output": event.payload["test_output"]}
        else:
            dx = Diagnosis.model_validate(event.payload)
            if dx.recommended_action != "rollback":
                return
            prev = inc.context.get("metrics", {}).get("previous_version")
            if not prev:
                return await self.escalate(inc.id, "rollback recommended but no previous version known", event)
            action = "rollback"
            summary = f"Roll back {inc.service} from {inc.context['metrics'].get('version')} to {prev}"
            details = {"to_version": prev, "diagnosis": dx.model_dump()}
        decision = self.ctx.policy.check_action(action, self.ctx.incidents.open_count())
        if not decision.allowed:
            await self.emit(Topics.POLICY_VIOLATION, inc.id, {"stage": "gate", "action": action,
                                                              "reasons": decision.reasons}, event)
            return await self.escalate(inc.id, f"{action} blocked: " + "; ".join(decision.reasons), event)
        if not decision.requires_approval:
            # Policy may allow some actions without approval; we still route through the gate for audit.
            pass
        self.ctx.incidents.transition(inc.id, "awaiting_approval", action=action)
        await self.ctx.approvals.request(inc.id, action, summary, details, source=self.name,
                                         causation_id=event.event_id)
