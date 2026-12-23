"""Deduplicates anomalies into incidents and assigns severity."""
from __future__ import annotations

from ..events import Event, Topics
from ..incidents import Incident
from .base import Agent


def signature(payload: dict) -> str:
    kind = payload["kind"]
    errs = payload.get("errors") or []
    if kind == "error_spike" and errs and errs[-1].get("frames"):
        f = errs[-1]["frames"][-1]
        return f"{payload['service']}:{kind}:{errs[-1]['type']}@{f['file']}:{f['func']}"
    if kind == "deploy_regression":
        return f"{payload['service']}:{kind}:{payload['metrics'].get('version')}"
    return f"{payload['service']}:{kind}"


def severity(payload: dict) -> str:
    m = payload["metrics"]
    if not m.get("healthy", True) or m["error_rate"] >= 0.5:
        return "sev1"
    if m["error_rate"] >= 0.1 or m["p95_ms"] >= 2000:
        return "sev2"
    return "sev3"


class TriageAgent(Agent):
    name = "triage"
    subscriptions = (Topics.ANOMALY,)

    async def handle(self, event: Event) -> None:
        p = event.payload
        sig = signature(p)
        existing = self.ctx.incidents.open_with_signature(sig)
        if existing:
            self.ctx.incidents.note(existing.id, "duplicate anomaly suppressed", event_id=event.event_id)
            return
        gate = self.ctx.policy.check_new_incident(self.ctx.incidents.open_count())
        if not gate.allowed:
            await self.emit(Topics.POLICY_VIOLATION, None, {"stage": "triage", "reasons": gate.reasons}, event)
            return
        inc = self.ctx.incidents.add(Incident(service=p["service"], kind=p["kind"], signature=sig,
                                              severity=severity(p),
                                              context={"metrics": p["metrics"], "errors": p.get("errors", []),
                                                       "detection": p.get("detection"),
                                                       "spans": p.get("spans")}))
        self.ctx.incidents.note(inc.id, "opened", anomaly=event.event_id)
        await self.emit(Topics.INCIDENT_OPENED, inc.id, inc.model_dump(), event)
