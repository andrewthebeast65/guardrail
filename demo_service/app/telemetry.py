"""In-process telemetry.

Two views of the same requests:

* a rolling window (``snapshot``) served as JSON on /internal/metrics, and
* cumulative Prometheus counters and a latency histogram (``prometheus_text``)
  served in the text exposition format on /metrics, for a Prometheus server to
  scrape and the platform to query with PromQL.

Captured exceptions (/internal/errors) stand in for a log/trace pipeline.
"""
import collections
import os
import threading
import time
import traceback

SERVICE_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


# Latency histogram bucket upper bounds, in seconds (Prometheus client defaults).
BUCKETS_S = (0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1.0, 2.5, 5.0, 7.5, 10.0)


def _escape(value: str) -> str:
    return str(value).replace("\\", "\\\\").replace("\n", "\\n").replace('"', '\\"')


def _labels(**kv) -> str:
    return "{" + ",".join(f'{k}="{_escape(v)}"' for k, v in kv.items()) + "}"


def _num(v: float) -> str:
    return repr(float(v)) if v != int(v) else str(int(v))


def _p95(latencies_ms: list[float]) -> float:
    lat = sorted(latencies_ms)
    return round(lat[min(len(lat) - 1, int(len(lat) * 0.95))], 1) if lat else 0.0


class Telemetry:
    def __init__(self, window_s: float = 30.0, max_errors: int = 50):
        self.window_s = window_s
        self._reqs: collections.deque = collections.deque()
        self._errors: collections.deque = collections.deque(maxlen=max_errors)
        self._lock = threading.Lock()
        # Cumulative series for /metrics, keyed by (method, path, code) and (method, path).
        self._count: dict[tuple[str, str, str], int] = {}
        self._hist: dict[tuple[str, str], list] = {}  # [bucket counts..., sum_s, count]
        self._declared: dict[tuple[str, str], tuple[str, ...]] = {}  # (method, path) -> codes

    def declare(self, method: str, path: str, codes: tuple[str, ...] = ("200", "500")) -> None:
        """Export a route's series at zero before its first request.

        Prometheus' ``increase()`` and ``rate()`` need two samples of a series. A counter that
        first appears already at 12, because a burst of failures landed between two scrapes,
        has no earlier sample to compare with, so the burst reads as an increase of zero and
        the monitor never sees it. Declaring the codes we alert on (5xx above all) up front
        gives every series a zero baseline; ``reset()`` keeps the declarations.
        """
        codes = tuple(str(c) for c in codes)
        with self._lock:
            self._declared[(method, path)] = codes
            self._init_declared((method, path), codes)

    def _init_declared(self, route: tuple[str, str], codes: tuple[str, ...]) -> None:
        for code in codes:
            self._count.setdefault((*route, code), 0)
        self._hist.setdefault(route, [0] * len(BUCKETS_S) + [0.0, 0])

    def _trim(self, now: float) -> None:
        while self._reqs and now - self._reqs[0][0] > self.window_s:
            self._reqs.popleft()

    def record(self, path: str, status: int, duration_ms: float, method: str = "GET") -> None:
        now = time.time()
        seconds = duration_ms / 1000.0
        with self._lock:
            self._reqs.append((now, path, status, duration_ms))
            self._trim(now)
            key = (method, path, str(status))
            self._count[key] = self._count.get(key, 0) + 1
            h = self._hist.setdefault((method, path), [0] * len(BUCKETS_S) + [0.0, 0])
            for i, le in enumerate(BUCKETS_S):
                if seconds <= le:
                    h[i] += 1
            h[-2] += seconds
            h[-1] += 1

    def record_error(self, exc: BaseException, method: str, path: str, body,
                     ids: dict[str, str] | None = None) -> None:
        """`ids` (see `tracing.span_ids`) says which traced request raised it."""
        frames = []
        for fr in traceback.extract_tb(exc.__traceback__):
            fn = os.path.abspath(fr.filename)
            if fn.startswith(SERVICE_ROOT + os.sep):
                frames.append({"file": os.path.relpath(fn, SERVICE_ROOT), "line": fr.lineno,
                               "func": fr.name, "code": fr.line})
        record = {
            "ts": time.time(), "type": type(exc).__name__, "message": str(exc),
            "request": {"method": method, "path": path, "json": body},
            "frames": frames, **(ids or {}),
        }
        if dependency := getattr(exc, "dependency", None):  # another service failed, not this one
            record["dependency"] = dependency
        with self._lock:
            self._errors.append(record)

    def snapshot(self) -> dict:
        now = time.time()
        with self._lock:
            self._trim(now)
            reqs = list(self._reqs)
        n = len(reqs)
        errors = sum(1 for r in reqs if r[2] >= 500)
        by_path: dict = {}
        latencies: dict[str, list[float]] = {}
        for _, p, s, d in reqs:
            e = by_path.setdefault(p, {"requests": 0, "errors": 0, "max_ms": 0.0})
            e["requests"] += 1
            e["errors"] += s >= 500
            e["max_ms"] = max(e["max_ms"], d)
            latencies.setdefault(p, []).append(d)
        for p, lat in latencies.items():
            by_path[p]["p95_ms"] = _p95(lat)
        return {"window_s": self.window_s, "requests": n, "errors": errors,
                "error_rate": errors / n if n else 0.0, "p95_ms": _p95([r[3] for r in reqs]),
                "by_path": by_path}

    def recent_errors(self, since: float = 0.0) -> list[dict]:
        with self._lock:
            return [e for e in self._errors if e["ts"] >= since]

    def prometheus_text(self, version: str, previous_version: str | None, deployed_at: float,
                        healthy: bool) -> str:
        """Render cumulative metrics in the Prometheus text exposition format (0.0.4).

        Request series carry the running release as a ``version`` label. Counters restart on
        every deploy anyway, but the label is what lets a PromQL query scope to the release that
        is running now: after a rollback, the bad release's 5xx live on series with the bad
        version, so they stop counting against the release that replaced them.
        """
        with self._lock:
            counts = sorted(self._count.items())
            hists = sorted((k, list(v)) for k, v in self._hist.items())
        out = ["# HELP http_requests_total HTTP requests handled, by release, method, route and status code.",
               "# TYPE http_requests_total counter"]
        for (method, path, code), n in counts:
            out.append(f"http_requests_total{_labels(version=version, method=method, path=path, code=code)} {n}")
        out += ["# HELP http_request_duration_seconds HTTP request latency.",
                "# TYPE http_request_duration_seconds histogram"]
        for (method, path), h in hists:
            for i, le in enumerate(BUCKETS_S):
                out.append("http_request_duration_seconds_bucket"
                           f"{_labels(version=version, method=method, path=path, le=_num(le))} {h[i]}")
            out.append("http_request_duration_seconds_bucket"
                       f"{_labels(version=version, method=method, path=path, le='+Inf')} {h[-1]}")
            out.append(f"http_request_duration_seconds_sum{_labels(version=version, method=method, path=path)} {_num(round(h[-2], 6))}")
            out.append(f"http_request_duration_seconds_count{_labels(version=version, method=method, path=path)} {h[-1]}")
        out += ["# HELP app_build_info Running release; always 1.",
                "# TYPE app_build_info gauge",
                f"app_build_info{_labels(version=version, previous_version=previous_version or '')} 1",
                "# HELP app_deployed_at_seconds Unix time the running release was deployed.",
                "# TYPE app_deployed_at_seconds gauge",
                f"app_deployed_at_seconds {_num(round(deployed_at, 3))}",
                "# HELP app_healthy 1 if the service's own health check passes, else 0.",
                "# TYPE app_healthy gauge",
                f"app_healthy {int(bool(healthy))}"]
        return "\n".join(out) + "\n"

    def reset(self) -> None:
        """Forget everything. Called on deploy: like a fresh process, counters restart from zero,
        which Prometheus' rate() and increase() treat as a counter reset. Declared routes are
        exported again at zero, as a restarted process would."""
        with self._lock:
            self._reqs.clear()
            self._errors.clear()
            self._count.clear()
            self._hist.clear()
            for route, codes in self._declared.items():
                self._init_declared(route, codes)


TELEMETRY = Telemetry()
