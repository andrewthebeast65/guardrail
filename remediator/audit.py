"""Append-only audit trail of every event and decision (JSONL)."""
from __future__ import annotations

import json
import os
import threading
import time
from typing import Any


class AuditLog:
    def __init__(self, path: str | None = None):
        self.path = path
        self.entries: list[dict[str, Any]] = []
        self._lock = threading.Lock()
        if path:
            os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)

    def write(self, kind: str, **data: Any) -> None:
        entry = {"ts": time.time(), "kind": kind, **data}
        with self._lock:
            self.entries.append(entry)
            if self.path:
                with open(self.path, "a") as f:
                    f.write(json.dumps(entry, default=str) + "\n")
