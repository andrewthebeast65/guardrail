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

Baselines live in memory. After a restart they warm up again, and until then the monitor's
static thresholds, which always apply, are the only check.
"""
from __future__ import annotations

import math
import time
from typing import Callable

from pydantic import BaseModel, Field, model_validator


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
