"""Mutable runtime state: deployed version and injected faults (demo only)."""
import time

DEPLOY = {"version": "1.4.0", "previous_version": None, "deployed_at": time.time(), "bad_release": False}
FAULTS = {"inventory_latency_ms": 0}
KNOWN_GOOD = {"1.4.0"}
