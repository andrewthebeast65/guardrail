"""Deduplicates anomalies into incidents and assigns severity."""
from __future__ import annotations

import time

from ..correlation import explains, first_request
from ..events import Event, Topics
from ..incidents import CLOSED, Incident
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
            self.ctx.incidents.update_context(existing.id, last_seen_at=event.ts)
            if not self._link_is_stale(existing, p):
                self.ctx.incidents.note(existing.id, "duplicate anomaly suppressed", event_id=event.event_id)
                return
        gate = self.ctx.policy.check_new_incident(self.ctx.incidents.open_count())
        if not gate.allowed:
            await self.emit(Topics.POLICY_VIOLATION, None, {"stage": "triage", "reasons": gate.reasons}, event)
            return
        context = {"metrics": p["metrics"], "errors": p.get("errors", []),
                   "detection": p.get("detection"), "spans": p.get("spans")}
        held = self._blames_dependency(p)
        if held:
            context["correlation"] = {**p["blame"],
                                      "hold_until": event.ts + self.ctx.policy.policy.correlation.hold_s}
        state = "correlating" if held else "open"
        if existing:
            existing.context.pop("correlation", None)
            self.ctx.incidents.update_context(existing.id, **context)
            inc = self.ctx.incidents.transition(existing.id, state, reason="its cause no longer explains it")
        else:
            inc = self.ctx.incidents.add(Incident(service=p["service"], kind=p["kind"], signature=sig, state=state,
                                                  severity=severity(p), context=context))
            self.ctx.incidents.note(inc.id, "opened", anomaly=event.event_id)
        dep = (p.get("blame") or {}).get("dependency")
        if dep and self.ctx.monitors(dep) and dep != p["service"] and dep not in self.ctx.dependencies.get(p["service"], ()):
            self.ctx.incidents.note(inc.id, "evidence blames a service that is missing from depends_on",
                                    dependency=dep, request=first_request(p["blame"]))
        if not held:  # else the correlation agent takes it from here
            await self.emit(Topics.INCIDENT_OPENED, inc.id, inc.model_dump(), event)

    def _blames_dependency(self, p: dict) -> bool:
        """Whether the evidence points to a service that this one depends on and that we watch too."""
        dep = (p.get("blame") or {}).get("dependency")
        return (dep is not None and dep != p["service"] and self.ctx.monitors(dep)
                and dep in self.ctx.dependencies.get(p["service"], ()))

    def _link_is_stale(self, existing: Incident, p: dict) -> bool:
        """Whether a linked incident fires again and the incident it is linked to is not why.

        Folding it in regardless would hide a new failure behind an old one for as long as the old one
        stays open, which for a pull request can be days.
        """
        if existing.state != "linked":
            return False
        root = self.ctx.incidents.get(existing.context["correlation"]["caused_by"])
        if root.state in CLOSED:
            return False  # the correlation agent is checking the recovery and escalates if there is none
        return not (self._blames_dependency(p) and
                    explains(root, p["blame"], time.time(), self.ctx.policy.policy.correlation.active_s))
