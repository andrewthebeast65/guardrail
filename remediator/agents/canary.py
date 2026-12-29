"""Watches the restored release after a rollback, and only then calls the incident mitigated.

A rollback that returned 200 proves that the old version is running, not that it works: the cause
may be a dependency, a migration the bad release ran, or data it wrote. So the restored release is
observed under real traffic and held to the standard that would page someone: the monitor's own
baselines and hard ceilings (`MonitorAgent.judge`).

Each check of a running canary is one of:

* waiting: the metrics do not show the restored release yet (it is starting, or not scraped),
* no_data: metrics unavailable, or fewer than `min_requests` requests in the window,
* failed: the monitor would alert on this snapshot, or the service cannot be reached,
* clean: enough traffic, and nothing to alert on.

It passes after `window_s` of uninterrupted clean checks. It fails after `max_failed_checks` failed
checks in total, or at once if another release replaces the one under observation. If neither happens
within `timeout_s` it is inconclusive. Anything but a pass goes to a human: no traffic is not health.

There is no traffic split. The rollback has already moved all traffic, so this is canary *analysis*
of the restored release, not a gradual shift.

It is driven by a timer and keeps its progress on the incident, rather than sleeping inside an event
handler, where a long observation would hold up the queue and look like a dead consumer to Redis.
"""
from __future__ import annotations

import logging
import time

from ..events import Topics
from ..incidents import Incident
from ..metrics import MetricsUnavailable
from .base import PollingAgent
from .monitor import MonitorAgent

log = logging.getLogger(__name__)


def new_canary(from_version: str | None, to_version: str, now: float) -> dict:
    """The progress record kept in `incident.context["canary"]`."""
    return {"status": "running", "from_version": from_version, "to_version": to_version, "started_at": now,
            "seen_at": None, "clean_since": None, "checks": 0, "clean_checks": 0, "failed_checks": 0,
            "last": None}


class CanaryAgent(PollingAgent):
    name = "canary"

    def __init__(self, ctx, monitor: MonitorAgent, clock=time.time):
        super().__init__(ctx, ctx.policy.policy.canary.interval_s)
        self.monitor = monitor
        self.clock = clock
        self._watching: set[str] = set()

    async def check_once(self) -> None:
        for inc in self.ctx.incidents.all():
            if inc.state == "canary":
                await self._check(inc)

    async def _check(self, inc: Incident) -> None:
        cfg = self.ctx.policy.policy.canary
        c = dict(inc.context["canary"])
        if inc.id not in self._watching:
            self._watching.add(inc.id)
            if c["checks"]:
                # A previous process started this one. Nobody watched during the gap, so start over.
                c = new_canary(c["from_version"], c["to_version"], self.clock())
                self.ctx.incidents.note(inc.id, "canary restarted after a platform restart")

        verdict, reason, m = await self._observe(c)
        now = self.clock()
        c["checks"] += 1
        c["last"] = {"verdict": verdict, "reason": reason,
                     **{k: m[k] for k in ("version", "requests", "error_rate", "p95_ms") if k in m}}
        if verdict != "waiting" and c["seen_at"] is None:
            c["seen_at"] = now
        if verdict == "clean":
            c["clean_checks"] += 1
            c["clean_since"] = now if c["clean_since"] is None else c["clean_since"]
        else:
            c["clean_since"] = None
        if verdict == "failed":
            c["failed_checks"] += 1
            self.ctx.incidents.note(inc.id, "canary check failed", reason=reason)

        if verdict == "replaced":
            return await self._finish(inc, c, "failed", reason)
        if c["failed_checks"] >= cfg.max_failed_checks:
            return await self._finish(inc, c, "failed", reason)
        if c["clean_since"] is not None and now - c["clean_since"] >= cfg.window_s:
            return await self._finish(inc, c, "passed", f"clean for {now - c['clean_since']:.0f}s under traffic")
        if now - c["started_at"] >= cfg.timeout_s:
            return await self._finish(inc, c, "inconclusive",
                                      f"not clean for {cfg.window_s:g}s in a row within {cfg.timeout_s:g}s; "
                                      f"last check: {reason or verdict}")
        self.ctx.incidents.update_context(inc.id, canary=c)

    async def _observe(self, c: dict) -> tuple[str, str, dict]:
        """(verdict, reason, snapshot) for the release under observation, right now."""
        want, seen = c["to_version"], c["seen_at"] is not None
        try:
            m = await self.blocking(self.monitor.metrics.snapshot)
        except MetricsUnavailable as exc:
            return ("no_data" if seen else "waiting"), f"metrics unavailable: {exc}", {}
        except Exception as exc:  # the service itself serves these metrics, and did not answer
            return ("failed" if seen else "waiting"), f"service unreachable: {type(exc).__name__}", {}
        version = m.get("version")
        if version != want:
            if not seen:
                return "waiting", f"metrics still show version {version}, not {want}", m
            if version is not None:
                return "replaced", f"release changed to {version} while {want} was under observation", m
        found, _ = self.monitor.judge(m)
        if found:
            return "failed", "; ".join(self._describe(d, m) for d in found.values()), m
        need = self.ctx.policy.policy.canary.min_requests
        if m["requests"] < need:
            return "no_data", f"only {m['requests']} requests in the window, need {need}", m
        return "clean", "", m

    @staticmethod
    def _describe(d: dict, m: dict) -> str:
        if d["reasons"] == ["unhealthy"]:
            return "service reports unhealthy"
        value = f"{d['value']:.1%}" if d["signal"] == "error_rate" else f"{d['value']:.0f} ms"
        routes = ", ".join(r["path"] for r in d["routes"])
        return (f"{d['signal'].removesuffix('_ms').replace('_', ' ')} {value} over {m['requests']} requests "
                f"({', '.join(r.replace('_', ' ') for r in d['reasons'])}{': ' + routes if routes else ''})")

    async def _finish(self, inc: Incident, c: dict, status: str, reason: str) -> None:
        c.update(status=status, reason=reason, finished_at=self.clock())
        self._watching.discard(inc.id)
        self.ctx.incidents.update_context(inc.id, canary=c)
        done = await self.emit(Topics.CANARY_COMPLETED, inc.id, c)
        if status == "passed":
            self.ctx.incidents.transition(inc.id, "mitigated", version=c["to_version"], canary=reason)
            await self.emit(Topics.RESOLVED, inc.id, {"how": "rollback", "version": c["to_version"]}, done)
        else:
            await self.escalate(inc.id, f"canary {status} after rollback to {c['to_version']}: {reason}", done,
                                canary=c)
