"""Executes an approved rollback and checks the service recovered."""
from __future__ import annotations

import asyncio

from ..events import Event, Topics
from .base import Agent


class RollbackAgent(Agent):
    name = "rollback"
    subscriptions = (Topics.APPROVAL_DECIDED,)

    def __init__(self, ctx, settle_s: float = 0.5):
        super().__init__(ctx)
        self.settle_s = settle_s

    async def handle(self, event: Event) -> None:
        req = event.payload
        if req["action"] != "rollback":
            return
        inc = self.ctx.incidents.get(event.incident_id)
        if req["status"] != "approved":
            return await self.escalate(inc.id, f"rollback {req['status']} by {req['decided_by']}", event)
        decision = self.ctx.policy.check_action("rollback")
        if not decision.allowed:
            return await self.escalate(inc.id, "rollback blocked at execution: " + "; ".join(decision.reasons), event)
        self.ctx.incidents.transition(inc.id, "mitigating")
        to_version = req["details"]["to_version"]
        result = await self.blocking(self.ctx.service.post, "/internal/rollback", {"to_version": to_version})
        self.ctx.policy.record("rollback")
        await self.emit(Topics.ACTION_EXECUTED, inc.id, {"action": "rollback", "to_version": to_version,
                                                         "result": result, "approved_by": req["decided_by"]}, event)
        await asyncio.sleep(self.settle_s)
        health = await self.blocking(self.ctx.service.get, "/internal/metrics")
        if health.get("healthy") and health.get("version") == to_version:
            self.ctx.incidents.transition(inc.id, "mitigated", version=to_version)
            await self.emit(Topics.RESOLVED, inc.id, {"how": "rollback", "version": to_version}, event)
        else:
            await self.escalate(inc.id, "service still unhealthy after rollback", event, metrics=health)
