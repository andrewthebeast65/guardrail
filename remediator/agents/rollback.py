"""Executes an approved rollback and hands the restored release to the canary agent (`canary.py`)."""
from __future__ import annotations

import time

from ..events import Event, Topics
from .base import Agent
from .canary import new_canary


class RollbackAgent(Agent):
    name = "rollback"
    subscriptions = (Topics.APPROVAL_DECIDED,)

    async def handle(self, event: Event) -> None:
        req = event.payload
        if req["action"] != "rollback":
            return
        inc = self.ctx.incidents.get(event.incident_id)
        if "canary" in inc.context:
            return  # delivered again: the rollback ran, and repeating it would restart the service
        if req["status"] != "approved":
            return await self.escalate(inc.id, f"rollback {req['status']} by {req['decided_by']}", event)
        decision = self.ctx.policy.check_action("rollback")
        if not decision.allowed:
            return await self.escalate(inc.id, "rollback blocked at execution: " + "; ".join(decision.reasons), event)
        service = self.ctx.target(inc.service).service
        self.ctx.incidents.transition(inc.id, "mitigating")
        to_version = req["details"]["to_version"]
        from_version = inc.context.get("metrics", {}).get("version")
        result = await self.blocking(service.post, "/internal/rollback", {"to_version": to_version})
        self.ctx.policy.record("rollback")
        await self.emit(Topics.ACTION_EXECUTED, inc.id, {"action": "rollback", "to_version": to_version,
                                                         "result": result, "approved_by": req["decided_by"]}, event)
        # Not mitigated yet: the canary agent decides that from how the restored release behaves.
        self.ctx.incidents.update_context(inc.id, canary=new_canary(from_version, to_version, time.time()))
        self.ctx.incidents.transition(inc.id, "canary", version=to_version)
