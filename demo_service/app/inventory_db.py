"""Client for the inventory database. Every call is one round trip and one client span.

Latency per round trip is injectable to simulate a slow database. A function `f(x)` that takes
one key may have a batch form `f_many(xs)`: one round trip, one result per key, in key order.
"""
import time

from . import state
from .tracing import client_span


def _round_trip() -> None:
    if state.FAULTS["inventory_latency_ms"]:
        time.sleep(state.FAULTS["inventory_latency_ms"] / 1000)


def reserve(sku: str) -> str:
    with client_span("inventory.reserve", **{"db.operation.name": "reserve"}):
        _round_trip()
        return sku


def reserve_many(skus: list[str]) -> list[str]:
    if not skus:
        return []
    with client_span("inventory.reserve", **{"db.operation.name": "reserve",
                                             "db.operation.batch.size": len(skus)}):
        _round_trip()
        return list(skus)
