"""Where the monitor reads service health from.

A `MetricsSource` returns one snapshot dict in the shape the monitor evaluates:

    requests, errors, error_rate, p95_ms, window_s,          # traffic over the window
    version, previous_version, deployed_at, healthy, source  # release and health

Two implementations:

* `ServiceMetricsSource` reads the service's own rolling-window JSON (`/internal/metrics`).
  No infrastructure needed; used by tests and the default demo.
* `PrometheusMetricsSource` asks a Prometheus server with PromQL, over the HTTP API, about
  the series the service exports on `/metrics`. This is the production path: the platform
  never talks to the service for metrics, and a scrape target that is down shows up as
  `healthy: False` instead of a failed poll.
"""
from __future__ import annotations

import json
import math
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, Callable, Protocol

from .service_client import ServiceClient


class MetricsUnavailable(RuntimeError):
    """The metrics backend could not answer; the monitor skips this poll."""


class MetricsSource(Protocol):
    name: str

    def snapshot(self) -> dict[str, Any]: ...


class ServiceMetricsSource:
    """The service's built-in rolling window, from `/internal/metrics`."""

    name = "service"

    def __init__(self, service: ServiceClient):
        self.service = service

    def snapshot(self) -> dict[str, Any]:
        return {**self.service.get("/internal/metrics"), "source": self.name}


HttpGet = Callable[[str], Any]  # url -> decoded JSON body


class PrometheusMetricsSource:
    """Service health from a Prometheus server.

    Expects the series the demo service exports (`http_requests_total{code}`,
    `http_request_duration_seconds` histogram, `app_build_info{version,previous_version}`,
    `app_deployed_at_seconds`, `app_healthy`) scraped under `job`. `window_s` is the PromQL
    range; keep it at least four scrape intervals so `rate()` has enough samples.
    """

    name = "prometheus"

    def __init__(self, base_url: str, job: str = "checkout", window_s: float = 30.0,
                 quantile: float = 0.95, timeout_s: float = 5.0, http_get: HttpGet | None = None):
        if not 0 < quantile < 1:
            raise ValueError("quantile must be between 0 and 1")
        self.base_url = base_url.rstrip("/")
        self.job = job
        self.window_s = window_s
        self.quantile = quantile
        self.timeout_s = timeout_s
        self._http_get = http_get or self._urllib_get
        # Never send monitoring queries through an outbound proxy.
        self._opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))

    # -- PromQL -------------------------------------------------------------------------------

    def queries(self) -> dict[str, str]:
        sel = f'job="{self.job}"'
        rng = f"[{int(self.window_s)}s]"
        return {
            "up": f"max(up{{{sel}}})",
            "requests": f"sum(increase(http_requests_total{{{sel}}}{rng}))",
            "errors": f'sum(increase(http_requests_total{{{sel},code=~"5.."}}{rng}))',
            "p95_s": (f"histogram_quantile({self.quantile}, sum by (le) "
                      f"(rate(http_request_duration_seconds_bucket{{{sel}}}{rng})))"),
            "healthy": f"min(app_healthy{{{sel}}})",
            "deployed_at": f"max(app_deployed_at_seconds{{{sel}}})",
            "build_info": f"app_build_info{{{sel}}}",
        }

    def snapshot(self) -> dict[str, Any]:
        q = self.queries()
        up = self._scalar(q["up"])
        if up is None:
            raise MetricsUnavailable(f"Prometheus has no scrape target for job={self.job!r}")
        snap: dict[str, Any] = {"source": self.name, "window_s": self.window_s, "requests": 0,
                                "errors": 0, "error_rate": 0.0, "p95_ms": 0.0, "version": None,
                                "previous_version": None, "deployed_at": 0.0, "healthy": False,
                                "scrape_up": up >= 1}
        if up < 1:
            # Target is down: the service is unreachable, which is itself the anomaly. The last
            # scraped series are stale, so release info is unknown.
            return snap
        requests = self._scalar(q["requests"]) or 0.0
        errors = self._scalar(q["errors"]) or 0.0
        p95_s = self._scalar(q["p95_s"])
        healthy = self._scalar(q["healthy"])
        info = self._query(q["build_info"])
        labels = info[0]["metric"] if info else {}
        snap.update(
            requests=int(round(requests)),
            errors=int(round(errors)),
            error_rate=errors / requests if requests > 0 else 0.0,
            p95_ms=round(p95_s * 1000, 1) if p95_s is not None else 0.0,
            healthy=healthy is not None and healthy >= 1,
            version=labels.get("version"),
            previous_version=labels.get("previous_version") or None,
            deployed_at=self._scalar(q["deployed_at"]) or 0.0,
        )
        return snap

    def wait_until_scraped(self, since: float, timeout_s: float = 30.0, poll_s: float = 0.5,
                           clock: Callable[[], float] = time.time,
                           sleep: Callable[[float], None] = time.sleep) -> float:
        """Block until Prometheus has scraped the target successfully at or after `since`.

        Call it after the service starts and before sending it traffic. Until that first scrape,
        Prometheus still reports the target as down (or holds no samples at all), and
        `increase()` has no zero baseline to measure the first requests from, so a burst that
        lands before the first scrape is invisible. Returns the scrape's timestamp.
        """
        query = f'max(timestamp(up{{job="{self.job}"}} == 1))'
        deadline = clock() + timeout_s
        while True:
            try:
                ts = self._scalar(query)
            except MetricsUnavailable:
                ts = None
            if ts is not None and ts >= since:
                return ts
            if clock() >= deadline:
                raise MetricsUnavailable(f"Prometheus has not scraped job={self.job!r} "
                                         f"since {since:.0f} (waited {timeout_s:.0f}s)")
            sleep(poll_s)

    # -- HTTP API -----------------------------------------------------------------------------

    def _query(self, promql: str) -> list[dict]:
        url = f"{self.base_url}/api/v1/query?" + urllib.parse.urlencode({"query": promql})
        try:
            body = self._http_get(url)
        except (urllib.error.URLError, OSError, ValueError) as exc:
            raise MetricsUnavailable(f"Prometheus query failed: {exc}") from exc
        if not isinstance(body, dict) or body.get("status") != "success":
            err = body.get("error") if isinstance(body, dict) else body
            raise MetricsUnavailable(f"Prometheus query {promql!r} failed: {err}")
        data = body.get("data") or {}
        if data.get("resultType") != "vector":
            raise MetricsUnavailable(f"unexpected result type {data.get('resultType')!r} for {promql!r}")
        return data.get("result") or []

    def _scalar(self, promql: str) -> float | None:
        """First sample of an aggregated query, or None when there is no data (empty or NaN)."""
        result = self._query(promql)
        if not result:
            return None
        try:
            value = float(result[0]["value"][1])
        except (KeyError, IndexError, TypeError, ValueError) as exc:
            raise MetricsUnavailable(f"malformed sample for {promql!r}: {result[0]!r}") from exc
        return None if math.isnan(value) else value

    def _urllib_get(self, url: str) -> Any:
        try:
            with self._opener.open(url, timeout=self.timeout_s) as r:
                return json.loads(r.read())
        except urllib.error.HTTPError as exc:  # Prometheus returns error JSON with 4xx/5xx
            try:
                return json.loads(exc.read())
            except ValueError:
                raise MetricsUnavailable(f"Prometheus returned HTTP {exc.code}") from exc
