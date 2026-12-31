"""Root-cause analysis: reasoner + source context -> Diagnosis."""
from __future__ import annotations

from typing import Any

from ..events import Event, Topics
from .base import Agent, read_sources


def incident_files(context: dict[str, Any]) -> list[str]:
    """Files the incident points at (stack frames, N+1 call site), whose source the reasoner sees."""
    files = {f["file"] for e in context.get("errors") or [] for f in e.get("frames", [])}
    n1 = (context.get("spans") or {}).get("n_plus_one") or {}
    return sorted(files | {f for f in (n1.get("file"), n1.get("client_file")) if f})


class DiagnosisAgent(Agent):
    name = "diagnosis"
    subscriptions = (Topics.INCIDENT_OPENED,)

    async def handle(self, event: Event) -> None:
        inc = self.ctx.incidents.transition(event.incident_id, "diagnosing")
        sources = read_sources(self.ctx.target(inc.service).repo_root, incident_files(inc.context))
        dx = await self.blocking(self.ctx.reasoner.diagnose, inc.model_dump(), sources)
        self.ctx.incidents.update_context(inc.id, diagnosis=dx.model_dump())
        self.ctx.incidents.note(inc.id, "diagnosed", reasoner=self.ctx.reasoner.name,
                                action=dx.recommended_action, confidence=dx.confidence)
        await self.emit(Topics.DIAGNOSIS, inc.id, dx.model_dump(), event)
        if dx.recommended_action == "escalate":
            await self.escalate(inc.id, f"diagnosis: {dx.summary}", event)
        elif dx.recommended_action == "code_fix" and not dx.repro_test:
            await self.escalate(inc.id, "code_fix recommended without a reproduction test", event)
