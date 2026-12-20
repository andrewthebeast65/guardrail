"""Where the monitor reads service health from.

A `MetricsSource` returns one snapshot dict in the shape the monitor evaluates:

    requests, errors, error_rate, p95_ms, window_s,          # traffic over the window
    by_path: {route: {requests, errors, p95_ms, ...}}        # the same, per route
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


def _promql_string(value: str) -> str:
    """Quote a label value for a PromQL matcher."""
    return '"' + str(value).replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n") + '"'


class PrometheusMetricsSource:
    """Service health from a Prometheus server.

    Expects the series the demo service exports (`http_requests_total{version,path,code}`,
    `http_request_duration_seconds` histogram, `app_build_info{version,previous_version}`,
    `app_deployed_at_seconds`, `app_healthy`) scraped under `job`. `window_s` is the longest
    PromQL range; keep it at least four scrape intervals so `rate()` has enough samples.

    Traffic queries are scoped to the running release, two ways:

    * by the `version` label, so after a rollback the bad release's 5xx (on series labelled
      with the bad version) no longer count against the release that replaced it, and
    * by time: the range never reaches back past `app_deployed_at_seconds`. A rollback returns
      to a version that has run before, so its own series still hold samples from before the
      bad deploy; the shorter range keeps those out.

    Right after a deploy the range is short and holds few samples, so the traffic numbers stay
    near zero (below the monitor's `min_requests`) until there is enough data to judge; the
    `app_healthy` gauge still reports a bad release at once. Requests served before the first
    scrape of a new release have no baseline sample and are not counted (see `Telemetry.declare`).
    """

    name = "prometheus"

    def __init__(self, base_url: str, job: str = "checkout", window_s: float = 30.0,
                 quantile: float = 0.95, timeout_s: float = 5.0, http_get: HttpGet | None = None,
                 clock: Callable[[], float] = time.time):
        if not 0 < quantile < 1:
            raise ValueError("quantile must be between 0 and 1")
        self.base_url = base_url.rstrip("/")
        self.job = job
        self.window_s = window_s
        self.quantile = quantile
        self.timeout_s = timeout_s
        self._http_get = http_get or self._urllib_get
        self._clock = clock
        # Never send monitoring queries through an outbound proxy.
        self._opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))

    # -- PromQL -------------------------------------------------------------------------------

    def release_queries(self) -> dict[str, str]:
        """Target and release state: asked first, since they decide the traffic queries' scope."""
        sel = f"job={_promql_string(self.job)}"
        return {
            "up": f"max(up{{{sel}}})",
            "healthy": f"min(app_healthy{{{sel}}})",
            "deployed_at": f"max(app_deployed_at_seconds{{{sel}}})",
            "build_info": f"app_build_info{{{sel}}}",
        }

    def range_s(self, deployed_at: float | None) -> int:
        """PromQL range in whole seconds: `window_s`, cut short to the time since the deploy."""
        window = self.window_s
        if deployed_at:
            window = min(window, self._clock() - deployed_at)
        return max(1, math.ceil(window))

    def traffic_queries(self, version: str | None = None, range_s: int | None = None) -> dict[str, str]:
        """Traffic over the range for the given release, overall and per route (`path`)."""
        sel = f"job={_promql_string(self.job)}"
        if version:
            sel += f",version={_promql_string(version)}"
        rng = f"[{range_s or max(1, math.ceil(self.window_s))}s]"
        buckets = f"rate(http_request_duration_seconds_bucket{{{sel}}}{rng})"
        return {
            "requests_by_path": f"sum by (path) (increase(http_requests_total{{{sel}}}{rng}))",
            "errors_by_path": f'sum by (path) (increase(http_requests_total{{{sel},code=~"5.."}}{rng}))',
            "p95_s": f"histogram_quantile({self.quantile}, sum by (le) ({buckets}))",
            "p95_s_by_path": f"histogram_quantile({self.quantile}, sum by (path, le) ({buckets}))",
        }

    def queries(self, version: str | None = None, range_s: int | None = None) -> dict[str, str]:
        return {**self.release_queries(), **self.traffic_queries(version, range_s)}

    def snapshot(self) -> dict[str, Any]:
        q = self.release_queries()
        up = self._scalar(q["up"])
        if up is None:
            raise MetricsUnavailable(f"Prometheus has no scrape target for job={self.job!r}")
        snap: dict[str, Any] = {"source": self.name, "window_s": self.window_s, "requests": 0,
                                "errors": 0, "error_rate": 0.0, "p95_ms": 0.0, "by_path": {},
                                "version": None, "previous_version": None, "deployed_at": 0.0,
                                "healthy": False, "scrape_up": up >= 1}
        if up < 1:
            # Target is down: the service is unreachable, which is itself the anomaly. The last
            # scraped series are stale, so release info is unknown.
            return snap
        healthy = self._scalar(q["healthy"])
        deployed_at = self._scalar(q["deployed_at"]) or 0.0
        info = self._query(q["build_info"])
        labels = info[0]["metric"] if info else {}
        version = labels.get("version")
        range_s = self.range_s(deployed_at)

        t = self.traffic_queries(version, range_s)
        requests = self._by_path(t["requests_by_path"])
        errors = self._by_path(t["errors_by_path"])
        p95_by_path = self._by_path(t["p95_s_by_path"])
        p95_s = self._scalar(t["p95_s"])
        by_path = {}
        for path in sorted(set(requests) | set(errors)):
            n, e = int(round(requests.get(path, 0.0))), int(round(errors.get(path, 0.0)))
            if n == 0 and e == 0:
                continue  # declared but idle routes
            by_path[path] = {"requests": n, "errors": e,
                             "p95_ms": round(p95_by_path[path] * 1000, 1) if path in p95_by_path else 0.0}
        total = sum(requests.values())
        total_errors = sum(errors.values())
        snap.update(
            window_s=float(range_s),
            requests=int(round(total)),
            errors=int(round(total_errors)),
            error_rate=total_errors / total if total > 0 else 0.0,
            p95_ms=round(p95_s * 1000, 1) if p95_s is not None else 0.0,
            by_path=by_path,
            healthy=healthy is not None and healthy >= 1,
            version=version,
            previous_version=labels.get("previous_version") or None,
            deployed_at=deployed_at,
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
        query = f"max(timestamp(up{{job={_promql_string(self.job)}}} == 1))"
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

    def _by_path(self, promql: str) -> dict[str, float]:
        """`sum by (path)` result as {path: value}, without series that have no data (NaN)."""
        out = {}
        for sample in self._query(promql):
            try:
                path, value = sample["metric"].get("path", ""), float(sample["value"][1])
            except (KeyError, IndexError, TypeError, ValueError) as exc:
                raise MetricsUnavailable(f"malformed sample for {promql!r}: {sample!r}") from exc
            if not math.isnan(value):
                out[path] = value
        return out

    def _urllib_get(self, url: str) -> Any:
        try:
            with self._opener.open(url, timeout=self.timeout_s) as r:
                return json.loads(r.read())
        except urllib.error.HTTPError as exc:  # Prometheus returns error JSON with 4xx/5xx
            try:
                return json.loads(exc.read())
            except ValueError:
                raise MetricsUnavailable(f"Prometheus returned HTTP {exc.code}") from exc
