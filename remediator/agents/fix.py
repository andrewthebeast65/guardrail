"""Generates a candidate patch and checks it against policy."""
from __future__ import annotations

from ..events import Diagnosis, Event, Topics
from .base import Agent, read_sources


class FixAgent(Agent):
    name = "fix"
    subscriptions = (Topics.REPRO, Topics.FIX_REJECTED)

    async def handle(self, event: Event) -> None:
        if event.topic == Topics.REPRO and not event.payload["reproduced"]:
            return
        inc = self.ctx.incidents.get(event.incident_id)
        vpol = self.ctx.policy.policy.verification
        if inc.fix_attempts >= vpol.max_fix_attempts:
            return await self.escalate(inc.id, f"no verified fix after {inc.fix_attempts} attempts", event)
        inc.fix_attempts += 1
        self.ctx.incidents.transition(inc.id, "fixing", attempt=inc.fix_attempts)
        dx = Diagnosis.model_validate(inc.context["diagnosis"])
        feedback = event.payload.get("output") if event.topic == Topics.FIX_REJECTED else None
        repro_out = event.payload.get("output", "") if event.topic == Topics.REPRO else ""
        repo_root = self.ctx.target(inc.service).repo_root
        sources = read_sources(repo_root, dx.suspected_files)
        patch = await self.blocking(self.ctx.reasoner.propose_fix, inc.model_dump(), dx, sources,
                                    repro_out, feedback)
        if patch is None:
            return await self.escalate(inc.id, f"{self.ctx.reasoner.name} reasoner produced no fix", event)
        decision = self.ctx.policy.check_patch(repo_root, patch)
        if not decision.allowed:
            await self.emit(Topics.POLICY_VIOLATION, inc.id,
                            {"stage": "fix", "reasons": decision.reasons, "patch": patch.model_dump()}, event)
            return await self.escalate(inc.id, "patch blocked by policy: " + "; ".join(decision.reasons), event)
        self.ctx.incidents.update_context(inc.id, proposed_patch=patch.model_dump())  # for restart recovery
        await self.emit(Topics.FIX_PROPOSED, inc.id, {"patch": patch.model_dump(), "attempt": inc.fix_attempts},
                        event)
