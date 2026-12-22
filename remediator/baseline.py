"""Learned baselines for the monitor's signals (error rate, p95 latency).

Static thresholds only catch a service once it crosses a fixed line. A service whose p95 is
normally 40 ms is badly degraded at 300 ms, long before a 500 ms threshold notices. A
`BaselineDetector` learns what normal looks like for each signal and flags a value that sits
well above it:

* An exponentially weighted moving average and variance (EWMA / EWMV) per signal. Weights halve
  every `half_life` samples, so the baseline follows slow drift (traffic mix, a slightly slower
  release) but a sudden step stands out.
* A value is anomalous when it exceeds `mean + k * spread`, where `spread` is the learned
  standard deviation, floored at `abs_floor` and at `rel_floor * mean`. The floors keep a very
  steady signal (variance near zero) from firing on a few milliseconds of jitter.
* Optional seasonality: with `season_s` and `buckets` set (say a day in 24 hourly buckets), each
  bucket keeps its own EWMA, so a nightly batch that is always slow is compared with previous
  nights rather than with the afternoon. A bucket that has not warmed up yet falls back to the
  overall baseline. Buckets follow the clock modulo `season_s`, i.e. UTC for a daily season.

Two rules keep an incident from teaching the baseline that it is normal: nothing is judged or
learned until a signal has `warmup` samples, and a sample that is judged anomalous is not learned.
The caller also skips samples that cannot be trusted (too little traffic, unhealthy target).

`ServiceBaselines` is what the monitor holds: one detector for the service as a whole and one per
route, so a slow or failing endpoint is noticed even when the rest of the traffic hides it in the
service-wide numbers. It writes what it learned through to a `StateBackend`, so a restart resumes
with warm baselines. Without a backend, or when the stored baselines are too old to trust, they warm
up again, and until then the monitor's static thresholds, which always apply, are the only check.
"""
from __future__ import annotations

import logging
import math
import time
from collections import OrderedDict
from typing import Any, Callable, Literal

from pydantic import BaseModel, Field, ValidationError, model_validator

from .state import BASELINES, StateBackend

log = logging.getLogger(__name__)


class SignalConfig(BaseModel):
    """Noise floors for one signal, in the signal's own units."""

    abs_floor: float = Field(ge=0)
    rel_floor: float = Field(default=0.0, ge=0)


def _default_signals() -> dict[str, SignalConfig]:
    return {
        # A few errors in a small window are normal noise; one point of error rate is the floor.
        "error_rate": SignalConfig(abs_floor=0.01),
        # p95 latency jitters by tens of milliseconds, and more on slower services.
        "p95_ms": SignalConfig(abs_floor=25.0, rel_floor=0.15),
    }


class BaselineConfig(BaseModel):
    enabled: bool = True
    half_life: float = Field(default=30.0, gt=0)   # samples (monitor polls)
    k: float = Field(default=4.0, gt=0)            # spreads above the mean that count as anomalous
    warmup: int = Field(default=10, ge=1)          # samples before a baseline is used
    season_s: float | None = Field(default=None, gt=0)
    buckets: int = Field(default=24, ge=1)
    signals: dict[str, SignalConfig] = Field(default_factory=_default_signals)

    # Per-route baselines. One route sees a fraction of the traffic, so its numbers are noisier
    # than the service's: ask for more requests, and for more than a stray error or two.
    routes: bool = True
    route_min_requests: int = Field(default=30, ge=1)  # per window, to judge or learn a route
    route_min_errors: int = Field(default=3, ge=1)     # per window, before an error rate can fire
    max_routes: int = Field(default=50, ge=1)          # least recently learned routes are dropped

    # Persistence (only with a state backend).
    save_interval_s: float = Field(default=10.0, ge=0)   # a crash loses at most this much learning
    max_age_s: float = Field(default=86400.0, gt=0)      # older stored baselines are not restored

    @model_validator(mode="after")
    def _season_needs_buckets(self) -> "BaselineConfig":
        if self.season_s is not None and self.buckets < 2:
            raise ValueError("a seasonal baseline needs at least 2 buckets")
        return self

    @property
    def alpha(self) -> float:
        return 1.0 - 0.5 ** (1.0 / self.half_life)


class Ewma:
    """Exponentially weighted mean and variance (West / Finch incremental form)."""

    __slots__ = ("alpha", "mean", "var", "n")

    def __init__(self, alpha: float):
        self.alpha = alpha
        self.mean = 0.0
        self.var = 0.0
        self.n = 0

    def update(self, x: float) -> None:
        if self.n == 0:
            self.mean = x
        else:
            diff = x - self.mean
            incr = self.alpha * diff
            self.mean += incr
            self.var = (1.0 - self.alpha) * (self.var + diff * incr)
        self.n += 1

    @property
    def std(self) -> float:
        return math.sqrt(max(self.var, 0.0))


class Verdict(BaseModel):
    """How one sample compares with its baseline. `ready` is False while warming up."""

    signal: str
    value: float
    ready: bool
    anomalous: bool = False
    baseline: float | None = None
    spread: float | None = None
    threshold: float | None = None
    samples: int = 0
    seasonal: bool = False


class BaselineDetector:
    def __init__(self, config: BaselineConfig | None = None, clock: Callable[[], float] = time.time):
        self.config = config or BaselineConfig()
        self._clock = clock
        self._overall: dict[str, Ewma] = {}
        self._seasonal: dict[tuple[str, int], Ewma] = {}

    def bucket(self, at: float | None = None) -> int | None:
        c = self.config
        if c.season_s is None:
            return None
        t = self._clock() if at is None else at
        return int((t % c.season_s) / (c.season_s / c.buckets)) % c.buckets

    def _model(self, signal: str, bucket: int | None) -> tuple[Ewma | None, bool]:
        """The baseline to judge against: the season bucket's when warm, else the overall one."""
        if bucket is not None:
            seasonal = self._seasonal.get((signal, bucket))
            if seasonal is not None and seasonal.n >= self.config.warmup:
                return seasonal, True
        return self._overall.get(signal), False

    def judge(self, signal: str, value: float, at: float | None = None) -> Verdict:
        """Compare a value with the learned baseline, without learning from it."""
        if signal not in self.config.signals:
            raise KeyError(f"no baseline configured for signal {signal!r}")
        model, seasonal = self._model(signal, self.bucket(at))
        if not self.config.enabled or model is None or model.n < self.config.warmup:
            return Verdict(signal=signal, value=value, ready=False, samples=model.n if model else 0)
        floors = self.config.signals[signal]
        spread = max(model.std, floors.abs_floor, floors.rel_floor * abs(model.mean))
        threshold = model.mean + self.config.k * spread
        return Verdict(signal=signal, value=value, ready=True, anomalous=value > threshold,
                       baseline=model.mean, spread=spread, threshold=threshold, samples=model.n,
                       seasonal=seasonal)

    def learn(self, signal: str, value: float, at: float | None = None) -> None:
        """Fold a trusted, non-anomalous sample into the overall and seasonal baselines."""
        if signal not in self.config.signals or not math.isfinite(value):
            return
        alpha = self.config.alpha
        self._overall.setdefault(signal, Ewma(alpha)).update(value)
        bucket = self.bucket(at)
        if bucket is not None:
            self._seasonal.setdefault((signal, bucket), Ewma(alpha)).update(value)

    def observe(self, signal: str, value: float, at: float | None = None) -> Verdict:
        """Judge a sample, then learn from it unless it was anomalous."""
        verdict = self.judge(signal, value, at)
        if not verdict.anomalous:
            self.learn(signal, value, at)
        return verdict

    def dump(self) -> "DetectorState":
        seasonal: dict[str, dict[int, EwmaState]] = {}
        for (signal, bucket), model in self._seasonal.items():
            seasonal.setdefault(signal, {})[bucket] = EwmaState.of(model)
        return DetectorState(overall={s: EwmaState.of(m) for s, m in self._overall.items()},
                             seasonal=seasonal)

    def restore(self, state: "DetectorState", seasonal: bool = True) -> None:
        """Load dumped baselines. Signals that are no longer configured are ignored."""
        alpha, known = self.config.alpha, self.config.signals
        self._overall = {s: e.model(alpha) for s, e in state.overall.items() if s in known}
        self._seasonal = {(s, b): e.model(alpha) for s, by_bucket in state.seasonal.items() if s in known
                          for b, e in by_bucket.items()} if seasonal else {}


class EwmaState(BaseModel):
    mean: float = Field(allow_inf_nan=False)
    var: float = Field(ge=0, allow_inf_nan=False)
    n: int = Field(ge=1)

    @classmethod
    def of(cls, e: Ewma) -> "EwmaState":
        return cls(mean=e.mean, var=max(e.var, 0.0), n=e.n)

    def model(self, alpha: float) -> Ewma:
        e = Ewma(alpha)
        e.mean, e.var, e.n = self.mean, self.var, self.n
        return e


class DetectorState(BaseModel):
    overall: dict[str, EwmaState] = Field(default_factory=dict)
    seasonal: dict[str, dict[int, EwmaState]] = Field(default_factory=dict)


class BaselineState(BaseModel):
    """The stored document: everything learned about one service."""

    format: Literal[1] = 1
    learned_at: float  # when a sample was last learned
    season_s: float | None = None
    buckets: int
    service: DetectorState
    routes: dict[str, DetectorState] = Field(default_factory=dict)  # least recently learned first


class ServiceBaselines:
    """The learned baselines of one service: service-wide, per route, and persisted.

    A failing backend never gets in the way of monitoring: a save that fails is logged and retried
    at the next one, and a stored document that cannot be read means a cold start.
    """

    def __init__(self, service: str, config: BaselineConfig | None = None,
                 backend: StateBackend | None = None, clock: Callable[[], float] = time.time):
        self.config = config or BaselineConfig()
        self.name = service
        self.service = BaselineDetector(self.config, clock)
        self.routes: OrderedDict[str, BaselineDetector] = OrderedDict()
        self._backend = backend if self.config.enabled else None
        self._clock = clock
        self._learned_at: float | None = None
        self._saved_at = -math.inf
        self._dirty = False
        self._restore()

    # -- judging and learning -----------------------------------------------------------------

    def _route_samples(self, by_path: dict[str, dict[str, Any]]) -> list[tuple[str, str, float, dict]]:
        """(route, signal, value, stats) for every route with enough traffic to say something."""
        if not (self.config.enabled and self.config.routes):
            return []
        out = []
        for path, stats in by_path.items():
            n = stats.get("requests", 0)
            if n < self.config.route_min_requests:
                continue
            values = {"error_rate": stats.get("errors", 0) / n}
            if stats.get("p95_ms"):  # absent or 0 when the source has no latency for the route
                values["p95_ms"] = float(stats["p95_ms"])
            out += [(path, s, v, stats) for s, v in values.items() if s in self.config.signals]
        return out

    def judge_routes(self, by_path: dict[str, dict[str, Any]], at: float) -> dict[str, list[dict]]:
        """Routes that are anomalous against their own baseline, by signal, worst first.

        "Worst" is how many spreads above its mean a route sits, not its absolute value: an
        export endpoint that always takes a second is not the one that just broke.
        """
        found: dict[str, list[dict]] = {}
        for path, signal, value, stats in self._route_samples(by_path):
            if path not in self.routes:
                continue
            if signal == "error_rate" and stats.get("errors", 0) < self.config.route_min_errors:
                continue
            verdict = self.routes[path].judge(signal, value, at)
            if verdict.anomalous:
                found.setdefault(signal, []).append({"path": path, **verdict.model_dump()})
        for hits in found.values():
            hits.sort(key=lambda h: (h["value"] - h["baseline"]) / (h["spread"] or 1e-9), reverse=True)
        return found

    def learn(self, values: dict[str, float], by_path: dict[str, dict[str, Any]], at: float) -> None:
        """Learn from a snapshot the caller trusts and found no anomaly in, and save if due."""
        for signal, value in values.items():
            self.service.learn(signal, value, at)
        for path, signal, value, _ in self._route_samples(by_path):
            detector = self.routes.setdefault(path, BaselineDetector(self.config, self._clock))
            self.routes.move_to_end(path)
            # Can still be anomalous here: a rate that is high on too few errors to fire.
            detector.observe(signal, value, at)
        while len(self.routes) > self.config.max_routes:
            self.routes.popitem(last=False)
        self._learned_at = at
        self._dirty = True
        if at - self._saved_at >= self.config.save_interval_s:
            self.save()

    # -- persistence --------------------------------------------------------------------------

    def save(self) -> None:
        """Write unsaved learning to the backend. Never raises."""
        if self._backend is None or not self._dirty:
            return
        # Also after a failure, so an unreachable backend is not retried on every poll.
        self._saved_at = self._learned_at
        doc = BaselineState(learned_at=self._learned_at, season_s=self.config.season_s,
                            buckets=self.config.buckets, service=self.service.dump(),
                            routes={p: d.dump() for p, d in self.routes.items()})
        try:
            self._backend.put(BASELINES, self.name, doc.model_dump_json())
            self._dirty = False
        except Exception as exc:
            log.warning("baselines: could not save for %s: %s", self.name, exc)

    def _restore(self) -> None:
        if self._backend is None:
            return
        try:
            raw = self._backend.load(BASELINES).get(self.name)
            if raw is None:
                return
            doc = BaselineState.model_validate_json(raw)
        except ValidationError as exc:
            log.warning("baselines: ignoring unreadable stored baselines for %s (%d errors)",
                        self.name, exc.error_count())
            return
        except Exception as exc:
            log.warning("baselines: could not load for %s: %s", self.name, exc)
            return
        age = self._clock() - doc.learned_at
        if age > self.config.max_age_s:
            log.warning("baselines: stored baselines for %s are %.0f s old; warming up again", self.name, age)
            return
        # Bucket numbers only mean the same thing under the same season layout.
        same_season = (doc.season_s, doc.buckets) == (self.config.season_s, self.config.buckets)
        self.service.restore(doc.service, same_season)
        if self.config.routes:
            for path, state in list(doc.routes.items())[-self.config.max_routes:]:
                self.routes[path] = BaselineDetector(self.config, self._clock)
                self.routes[path].restore(state, same_season)
        self._learned_at = doc.learned_at
