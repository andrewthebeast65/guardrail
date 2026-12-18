"""Polls service health from a metrics source and emits anomalies.

The metrics source is pluggable (see `remediator/metrics.py`): the service's own JSON window by
default, or Prometheus. Captured exceptions always come from the service's error feed, which
stands in for a log/trace pipeline.
"""
from __future__ import annotations

import asyncio
import logging
import time

from pydantic import BaseModel

from ..events import Topics
from ..metrics import MetricsSource, MetricsUnavailable, ServiceMetricsSource
from .base import Agent

log = logging.getLogger(__name__)


class Thresholds(BaseModel):
    min_requests: int = 10
    error_rate: float = 0.05
    p95_ms: float = 500.0
    deploy_window_s: float = 300.0
    cooldown_s: float = 60.0


class MonitorAgent(Agent):
    name = "monitor"

    def __init__(self, ctx, thresholds: Thresholds | None = None, interval_s: float = 2.0,
                 metrics: MetricsSource | None = None):
        super().__init__(ctx)
        self.t = thresholds or Thresholds()
        self.metrics = metrics or ServiceMetricsSource(ctx.service)
        self.interval_s = interval_s
        self._last_fired: dict[str, float] = {}
        self._task: asyncio.Task | None = None

    def evaluate(self, m: dict) -> list[str]:
        kinds = []
        enough = m["requests"] >= self.t.min_requests
        recent_deploy = m.get("previous_version") and time.time() - m["deployed_at"] < self.t.deploy_window_s
        if (enough and m["error_rate"] > self.t.error_rate) or not m.get("healthy", True):
            kinds.append("deploy_regression" if recent_deploy else "error_spike")
        if enough and m["p95_ms"] > self.t.p95_ms:
            kinds.append("latency_spike")
        return kinds

    async def check_once(self) -> list[str]:
        try:
            m = await self.blocking(self.metrics.snapshot)
        except MetricsUnavailable as exc:
            # No data is not evidence of an incident: skip this poll rather than guess.
            log.warning("monitor: metrics unavailable from %s: %s", self.metrics.name, exc)
            return []
        fired = []
        now = time.time()
        for kind in self.evaluate(m):
            if now - self._last_fired.get(kind, 0) < self.t.cooldown_s:
                continue
            self._last_fired[kind] = now
            errors = []
            if kind in ("error_spike", "deploy_regression"):
                errors = await self._recent_errors(now - m["window_s"])
            await self.emit(Topics.ANOMALY, None, {"service": self.ctx.service.name, "kind": kind,
                                                   "metrics": m, "errors": errors[-5:]})
            fired.append(kind)
        return fired

    async def _recent_errors(self, since: float) -> list[dict]:
        """Captured exceptions for the anomaly. If the service cannot be reached (it may be the
        thing that is down), the anomaly still fires, just without stack traces."""
        try:
            return await self.blocking(self.ctx.service.get, f"/internal/errors?since={since}")
        except Exception as exc:
            log.warning("monitor: could not fetch captured errors: %s", exc)
            return []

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
