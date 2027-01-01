"""Which services call which, as seen in their request traces, next to what `depends_on` declares.

The declared graph is what correlation trusts. A call missing from it means that a caller's failures
are never tied to the service that causes them, and nobody notices until that service breaks. So the
two are compared all the time, and a difference is reported. It is never corrected automatically:
trace data must not decide which service takes the blame.
"""
from __future__ import annotations

from collections.abc import Callable, Collection
from dataclasses import dataclass, field
from typing import Any


@dataclass
class _Seen:
    requests: int = 0                                          # traced requests examined
    since: float = 0.0                                         # end of the newest one, on the service's clock
    calls: dict[str, float] = field(default_factory=dict)      # service called -> when last seen


class ObservedCalls:
    """Kept in memory only: after a restart it fills again from live traffic."""

    def __init__(self) -> None:
        self._seen: dict[str, _Seen] = {}

    def since(self, service: str) -> float:
        return self._seen.get(service, _Seen()).since

    def record(self, service: str, traces: list[dict[str, Any]]) -> set[str]:
        """Take in the traces that ended after `since(service)`. Returns services seen called for the first time."""
        seen = self._seen.setdefault(service, _Seen())
        fresh = [t for t in traces if t["ts"] > seen.since]
        new = set()
        for t in fresh:
            for span in t["spans"]:
                callee = span["attributes"].get("peer.service")
                if callee and callee != service:
                    if callee not in seen.calls:
                        new.add(callee)
                    seen.calls[callee] = max(t["ts"], seen.calls.get(callee, 0.0))
        seen.requests += len(fresh)
        seen.since = max((t["ts"] for t in fresh), default=seen.since)
        return new

    def report(self, service: str, declared: Collection[str], monitored: Callable[[str], bool]) -> dict[str, Any]:
        """`undeclared` is a mistake in the configuration: a call to a monitored service that correlation
        cannot use. Calls to anything else are only listed. `not_seen` may only mean too little traffic
        so far, which `traced_requests` tells."""
        seen = self._seen.get(service, _Seen())
        return {"service": service, "declared": sorted(declared), "traced_requests": seen.requests,
                "calls": [{"service": s, "last_seen_at": ts, "declared": s in declared, "monitored": monitored(s)}
                          for s, ts in sorted(seen.calls.items())],
                "undeclared": sorted(s for s in seen.calls if s not in declared and monitored(s)),
                "not_seen": sorted(set(declared) - set(seen.calls))}
