"""Ties the incident of a service that fails because a dependency does to the dependency's incident.

One broken service makes its callers fail too. Without this, each caller gets an incident, a page and
perhaps a proposed fix of its own, for a fault that is somewhere else.

Triage puts an incident whose evidence blames a monitored dependency in `correlating`. From there:

* `linked`, once the dependency has an incident in progress that explains it, or after `hold_s` a
  finished one that is still firing. Nothing is diagnosed or changed for
  the caller; the dependency's incident lists it under `affected`.
* `open`, after `hold_s` without one: the caller is diagnosed on its own, as if never held. The two
  monitors poll separately, so the caller often fires first; that is what the hold is for.

A linked incident is not closed on the word of the other one. When the cause is fixed, the caller has
to show clean traffic itself. If it still fails after `recovery_s`, it is escalated.

Like the canary, it is driven by a timer and keeps its progress on the incident, so a restart carries on.
"""
from __future__ import annotations

import logging
import time

from ..correlation import find_root, first_request
from ..events import Topics
from ..incidents import CLOSED, Incident
from .base import PollingAgent
from .monitor import MonitorAgent, describe

log = logging.getLogger(__name__)


class CorrelationAgent(PollingAgent):
    name = "correlation"

    def __init__(self, ctx, monitors: dict[str, MonitorAgent], interval_s: float = 1.0, clock=time.time):
        super().__init__(ctx, interval_s)
        self.monitors = monitors
        self.clock = clock

    async def check_once(self) -> None:
        for inc in self.ctx.incidents.all():
            if inc.state == "correlating":
                await self._decide(inc)
            elif inc.state == "linked":
                await self._follow(inc)

    async def _decide(self, inc: Incident) -> None:
        c = inc.context["correlation"]
        now = self.clock()
        held_out = now >= c["hold_until"]
        root = find_root(self.ctx.incidents, inc, c, now, self.ctx.policy.policy.correlation.active_s, final=held_out)
        if root is not None:
            self.ctx.incidents.update_context(inc.id, correlation={**c, "caused_by": root.id})
            self.ctx.incidents.transition(inc.id, "linked", caused_by=root.id, service=root.service, request=first_request(c))
            affected = [a for a in root.context.get("affected", []) if a["incident_id"] != inc.id]
            self.ctx.incidents.update_context(
                root.id, affected=[*affected, {"incident_id": inc.id, "service": inc.service, "kind": inc.kind}])
            self.ctx.incidents.note(root.id, "also affects", service=inc.service, incident=inc.id)
            await self.emit(Topics.CORRELATED, inc.id, {"caused_by": root.id, **c})
        elif held_out:
            self.ctx.incidents.transition(inc.id, "open", reason=f"no incident on {c['dependency']} explains it")
            await self.emit(Topics.INCIDENT_OPENED, inc.id, inc.model_dump())

    async def _follow(self, inc: Incident) -> None:
        c = inc.context["correlation"]
        root = self.ctx.incidents.get(c["caused_by"])
        if root.state not in CLOSED:
            return
        if "cause_closed_at" not in c:
            c = {**c, "cause_closed_at": self.clock()}
            self.ctx.incidents.update_context(inc.id, correlation=c)
        verdict, reason = await self._observe(inc.service)
        overdue = self.clock() - c["cause_closed_at"] >= self.ctx.policy.policy.correlation.recovery_s
        if verdict == "clean" or (verdict == "quiet" and overdue):
            self.ctx.incidents.transition(inc.id, "resolved", reason=reason, caused_by=root.id)
            await self.emit(Topics.RESOLVED, inc.id, {"how": "dependency_recovered", "caused_by": root.id})
        elif overdue:
            await self.escalate(inc.id, f"still failing after {root.id} on {root.service} was {root.state}: {reason}")

    async def _observe(self, service: str) -> tuple[str, str]:
        """(clean, quiet, failing or unknown; why) for the caller, right now."""
        monitor = self.monitors.get(service)
        if monitor is None:
            return "unknown", "the service is no longer monitored"
        try:
            m = await self.blocking(monitor.metrics.snapshot)
        except Exception as exc:
            return "unknown", f"no metrics: {type(exc).__name__}: {exc}"
        found, _ = monitor.judge(m)
        if found:
            return "failing", "; ".join(describe(d, m) for d in found.values())
        if m["requests"] < monitor.t.min_requests:
            return "quiet", f"no failures, but only {m['requests']} requests to judge by"
        return "clean", f"clean over {m['requests']} requests"
