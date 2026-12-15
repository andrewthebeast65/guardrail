"""Inventory reservation. Per-item latency is injectable to simulate a slow dependency."""
import time

from . import state


def reserve(items: list[dict]) -> list[str]:
    reserved = []
    for item in items:
        # Simulated per-item round trip to the inventory database (N+1 pattern).
        if state.FAULTS["inventory_latency_ms"]:
            time.sleep(state.FAULTS["inventory_latency_ms"] / 1000)
        reserved.append(item.get("sku", "?"))
    return reserved
