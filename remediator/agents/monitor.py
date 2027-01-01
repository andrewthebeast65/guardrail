"""Polls service health from a metrics source and emits anomalies.

Each signal (error rate, p95 latency) is checked two ways:

* against a learned baseline (`remediator/baseline.py`): EWMA mean and spread, optionally per
  season bucket, so a step well above what is normal for this service fires even when it is
  still under the static line. Busy routes are also checked against their own baselines, so one
  bad endpoint is not averaged away by healthy traffic elsewhere, and
* against the static thresholds in `Thresholds`, which act as hard SLO ceilings. They always
  apply, also while baselines warm up (a first start, or a restart with nothing stored) and for a service that has
  been bad from the start, which a baseline would otherwise learn as normal.

The metrics source is pluggable (see `remediator/metrics.py`): the service's own JSON window by
default, or Prometheus. Captured exceptions and request traces always come from the service's own
feeds, which stand in for a log/trace pipeline. A latency anomaly carries a summary of the slow
route's traces (`remediator/tracing.py`).

When an anomaly blames another monitored service, a few of the failed or slow calls are followed into
that service's traces, so the incident names the exact requests behind it. Traces are also read on a slow
timer, to compare the calls a service makes with its `depends_on` (`remediator/dependencies.py`).
"""
from __future__ import annotations

import asyncio
import logging
import time
import urllib.parse

from pydantic import BaseModel

from ..baseline import BaselineConfig, ServiceBaselines
from ..correlation import blame
from ..events import Topics
from ..metrics import MetricsSource, MetricsUnavailable, ServiceMetricsSource
from ..service_client import ServiceClient
from ..state import StateBackend
from ..tracing import analyze, calls_to, follow, slow_route
from .base import Agent

log = logging.getLogger(__name__)

MAX_FOLLOWED = 3        # calls followed into the blamed service, per anomaly
FOLLOW_TIMEOUT_S = 3.0  # for all of it: the blamed service may hang, and the anomaly must not wait for it
DEPENDENCY_CHECK_S = 30.0


class Thresholds(BaseModel):
    min_requests: int = 10        # below this, a window is too small to judge or learn from
    error_rate: float = 0.05      # hard ceiling
    p95_ms: float = 500.0         # hard ceiling
    deploy_window_s: float = 300.0
    cooldown_s: float = 60.0
    baseline: BaselineConfig = BaselineConfig()


SIGNALS = {"error_rate": ("error_spike", "error_rate"), "p95_ms": ("latency_spike", "p95_ms")}


def describe(d: dict, m: dict) -> str:
    """One `detection` in words, with the numbers of the snapshot it came from."""
    if d["reasons"] == ["unhealthy"]:
        return "service reports unhealthy"
    value = f"{d['value']:.1%}" if d["signal"] == "error_rate" else f"{d['value']:.0f} ms"
    routes = ", ".join(r["path"] for r in d["routes"])
    return (f"{d['signal'].removesuffix('_ms').replace('_', ' ')} {value} over {m['requests']} requests "
            f"({', '.join(r.replace('_', ' ') for r in d['reasons'])}{': ' + routes if routes else ''})")


class MonitorAgent(Agent):
    name = "monitor"

    def __init__(self, ctx, thresholds: Thresholds | None = None, interval_s: float = 2.0,
                 metrics: MetricsSource | None = None, clock=time.time,
                 state: StateBackend | None = None, service: ServiceClient | None = None):
        super().__init__(ctx)
        self.service = service or ctx.service
        self.t = thresholds or Thresholds()
        self.metrics = metrics or ServiceMetricsSource(self.service)
        self.clock = clock
        self.baselines = ServiceBaselines(self.service.name, self.t.baseline, state, clock)
        self.baseline = self.baselines.service  # the service-wide detector
        self.interval_s = interval_s
        self._last_fired: dict[str, float] = {}
        self._dependencies_checked_at = float("-inf")
        self._task: asyncio.Task | None = None

    def assess(self, m: dict) -> dict[str, dict]:
        """Anomaly kinds in this snapshot, each with why it fired (`detection`).

        Learns from the snapshot when it is trustworthy and clean: enough traffic, healthy, and
        nothing fired. A snapshot that fired is never learned, so an incident cannot become the
        new normal while it lasts.
        """
        found, trusted = self.judge(m)
        if trusted and not found:
            self.baselines.learn({s: float(m[s]) for s in SIGNALS}, m.get("by_path") or {}, self.clock())
        return found

    def judge(self, m: dict) -> tuple[dict[str, dict], bool]:
        """What `assess` would report, without learning from it, and whether the snapshot can be
        compared with the baselines at all (enough traffic, healthy). The canary after a rollback
        uses this to hold the restored release to the same standard.

        Routes are judged against their baselines only: the static ceilings are service-level
        objectives, and a route may be slower than them by design.
        """
        now = self.clock()
        enough = m["requests"] >= self.t.min_requests
        healthy = m.get("healthy", True)
        judged = enough and healthy
        verdicts = {s: self.baseline.judge(s, float(m[s]), now) for s in SIGNALS} if judged else {}
        by_path = m.get("by_path") or {}
        routes = self.baselines.judge_routes(by_path, now) if judged else {}

        found: dict[str, dict] = {}
        for signal, (kind, ceiling_attr) in SIGNALS.items():
            ceiling = getattr(self.t, ceiling_attr)
            reasons = []
            if enough and m[signal] > ceiling:
                reasons.append("ceiling")
            verdict = verdicts.get(signal)
            if verdict is not None and verdict.anomalous:
                reasons.append("baseline")
            if signal in routes:
                reasons.append("route_baseline")
            if signal == "error_rate" and not healthy:
                reasons.append("unhealthy")
            if not reasons:
                continue
            if kind == "error_spike":
                recent_deploy = m.get("previous_version") and now - m["deployed_at"] < self.t.deploy_window_s
                kind = "deploy_regression" if recent_deploy else "error_spike"
            found[kind] = {"signal": signal, "value": m[signal], "reasons": reasons, "ceiling": ceiling,
                           "baseline": verdict.model_dump() if verdict is not None else None,
                           "routes": routes.get(signal, [])}
        return found, judged

    def evaluate(self, m: dict) -> list[str]:
        return list(self.assess(m))

    async def check_once(self) -> list[str]:
        try:
            m = await self.blocking(self.metrics.snapshot)
        except MetricsUnavailable as exc:
            # No data is not evidence of an incident: skip this poll rather than guess.
            log.warning("monitor: metrics unavailable from %s: %s", self.metrics.name, exc)
            return []
        fired = []
        now = self.clock()
        for kind, detection in self.assess(m).items():
            if now - self._last_fired.get(kind, 0) < self.t.cooldown_s:
                continue
            self._last_fired[kind] = now
            errors = []
            if kind in ("error_spike", "deploy_regression"):
                errors = await self._recent_errors(now - m["window_s"])
            spans, traces = None, []
            if kind == "latency_spike":
                spans, traces = await self._trace_summary(now - m["window_s"], slow_route(m, detection))
            blamed = blame(kind, errors, spans)
            if blamed:
                blamed["requests"] = await self._follow_calls(blamed["dependency"], errors, traces)
            await self.emit(Topics.ANOMALY, None, {"service": self.service.name, "kind": kind,
                                                   "metrics": m, "errors": errors[-5:],
                                                   "detection": detection, "spans": spans,
                                                   "blame": blamed})
            fired.append(kind)
        if now - self._dependencies_checked_at >= DEPENDENCY_CHECK_S:
            self._dependencies_checked_at = now
            await self._check_dependencies()
        return fired

    async def _recent_errors(self, since: float) -> list[dict]:
        """Captured exceptions for the anomaly. If the service cannot be reached (it may be the
        thing that is down), the anomaly still fires, just without stack traces."""
        try:
            return await self.blocking(self.service.get, f"/internal/errors?since={since}")
        except Exception as exc:
            log.warning("monitor: could not fetch captured errors: %s", exc)
            return []

    async def _trace_summary(self, since: float, path: str | None) -> tuple[dict | None, list[dict]]:
        """Where the slow route spends its time, and the traces that say so. Like stack traces, nice to
        have: the anomaly fires without it if the trace feed cannot be read."""
        query = {"since": since, **({"path": path} if path else {})}
        try:
            traces = await self.blocking(self.service.get,
                                         "/internal/traces?" + urllib.parse.urlencode(query))
            return analyze(traces, path), traces
        except Exception as exc:
            log.warning("monitor: could not analyze request traces: %s", exc)
            return None, []

    async def _follow_calls(self, dependency: str, errors: list[dict], traces: list[dict]) -> list[dict]:
        """The requests in `dependency` behind this anomaly: behind the newest captured errors that blame
        it, or else behind the slowest of `traces`. Evidence only; the anomaly fires without it too."""
        if not self.ctx.monitors(dependency):
            return []
        callee = self.ctx.target(dependency).service

        async def read(client: ServiceClient, path: str, **query) -> list[dict]:
            return await self.blocking(client.get, f"{path}?{urllib.parse.urlencode(query, doseq=True)}")

        try:
            async with asyncio.timeout(FOLLOW_TIMEOUT_S):
                if errors:
                    ids = [(e["trace_id"], e["span_id"]) for e in reversed(errors) if e.get("trace_id")
                           and (e.get("dependency") or {}).get("service") == dependency][:MAX_FOLLOWED]
                    if not ids:
                        return []
                    found = {(t["trace_id"], t["span_id"]): t for t in await read(
                        self.service, "/internal/traces", trace_id=[t for t, _ in ids], limit=100)}
                    traces = [found[i] for i in ids if i in found]
                calls = calls_to(dependency, traces, failed=bool(errors))[:MAX_FOLLOWED]
                if not calls:
                    return []
                return follow(dependency, calls,
                              await read(callee, "/internal/traces", trace_id=[c["trace_id"] for c in calls], limit=100),
                              await read(callee, "/internal/errors"))
        except Exception as exc:
            log.warning("monitor: could not follow calls from %s to %s: %s", self.service.name, dependency,
                        exc or type(exc).__name__)
            return []

    async def _check_dependencies(self) -> None:
        """Note which services this one calls, and warn once about each that `depends_on` leaves out."""
        name, calls = self.service.name, self.ctx.calls
        query = urllib.parse.urlencode({"since": calls.since(name), "limit": 100})
        try:
            new = calls.record(name, await self.blocking(self.service.get, f"/internal/traces?{query}"))
        except Exception as exc:
            log.warning("monitor: could not read the calls that %s makes: %s", name, exc)
            return
        for callee in sorted(filter(self.ctx.monitors, new - self.ctx.dependencies.get(name, frozenset()))):
            log.warning("%s calls %s, which is missing from its depends_on: failures that %s causes there "
                        "will not be correlated", name, callee, callee)

    async def _loop(self) -> None:
        while True:
            try:
                await self.check_once()
            except Exception:
                log.exception("monitor poll failed")
            await asyncio.sleep(self.interval_s)

    def start(self) -> None:
        self._task = asyncio.create_task(self._loop())

    async def stop(self) -> None:
        if self._task:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
        self.baselines.save()
