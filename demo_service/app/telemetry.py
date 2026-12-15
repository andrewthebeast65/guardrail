"""In-process rolling-window telemetry.

Stand-in for Prometheus metrics plus a log/trace pipeline: the monitor agent
reads /internal/metrics and /internal/errors from it.
"""
import collections
import os
import threading
import time
import traceback

SERVICE_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


class Telemetry:
    def __init__(self, window_s: float = 30.0, max_errors: int = 50):
        self.window_s = window_s
        self._reqs: collections.deque = collections.deque()
        self._errors: collections.deque = collections.deque(maxlen=max_errors)
        self._lock = threading.Lock()

    def _trim(self, now: float) -> None:
        while self._reqs and now - self._reqs[0][0] > self.window_s:
            self._reqs.popleft()

    def record(self, path: str, status: int, duration_ms: float) -> None:
        now = time.time()
        with self._lock:
            self._reqs.append((now, path, status, duration_ms))
            self._trim(now)

    def record_error(self, exc: BaseException, method: str, path: str, body) -> None:
        frames = []
        for fr in traceback.extract_tb(exc.__traceback__):
            fn = os.path.abspath(fr.filename)
            if fn.startswith(SERVICE_ROOT + os.sep):
                frames.append({"file": os.path.relpath(fn, SERVICE_ROOT), "line": fr.lineno,
                               "func": fr.name, "code": fr.line})
        with self._lock:
            self._errors.append({
                "ts": time.time(), "type": type(exc).__name__, "message": str(exc),
                "request": {"method": method, "path": path, "json": body},
                "frames": frames,
            })

    def snapshot(self) -> dict:
        now = time.time()
        with self._lock:
            self._trim(now)
            reqs = list(self._reqs)
        n = len(reqs)
        errors = sum(1 for r in reqs if r[2] >= 500)
        lat = sorted(r[3] for r in reqs)
        p95 = lat[min(n - 1, int(n * 0.95))] if n else 0.0
        by_path: dict = {}
        for _, p, s, d in reqs:
            e = by_path.setdefault(p, {"requests": 0, "errors": 0, "max_ms": 0.0})
            e["requests"] += 1
            e["errors"] += s >= 500
            e["max_ms"] = max(e["max_ms"], d)
        return {"window_s": self.window_s, "requests": n, "errors": errors,
                "error_rate": errors / n if n else 0.0, "p95_ms": round(p95, 1), "by_path": by_path}

    def recent_errors(self, since: float = 0.0) -> list[dict]:
        with self._lock:
            return [e for e in self._errors if e["ts"] >= since]

    def reset(self) -> None:
        with self._lock:
            self._reqs.clear()
            self._errors.clear()


TELEMETRY = Telemetry()
