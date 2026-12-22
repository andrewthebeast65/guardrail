"""Durable state for incidents, approvals and learned baselines, so the platform survives restarts.

The stores in `incidents.py` and `approvals.py` keep an in-memory working set for fast,
synchronous reads by agents, and write every change through to a `StateBackend`. On start they
load whatever the backend already holds, so a restarted platform still knows its open incidents
and, more importantly, its pending approvals: a human can approve a fix that was requested
before the restart. The monitor's learned baselines (`baseline.py`) are stored the same way, one
document per service, but saved every few seconds rather than on every change.

The platform assumes a single writer per key prefix. Two platform processes sharing one prefix
would overwrite each other's records.
"""
from __future__ import annotations

from abc import ABC, abstractmethod

INCIDENTS = "incidents"
APPROVALS = "approvals"
BASELINES = "baselines"


class StateBackend(ABC):
    """A namespaced key/value store of JSON documents."""

    @abstractmethod
    def put(self, kind: str, key: str, doc: str) -> None: ...

    @abstractmethod
    def load(self, kind: str) -> dict[str, str]: ...


class MemoryStateBackend(StateBackend):
    """Process-local backend. Sharing one instance between two platforms simulates a restart."""

    def __init__(self):
        self._data: dict[str, dict[str, str]] = {}

    def put(self, kind: str, key: str, doc: str) -> None:
        self._data.setdefault(kind, {})[key] = doc

    def load(self, kind: str) -> dict[str, str]:
        return dict(self._data.get(kind, {}))


class RedisStateBackend(StateBackend):
    """One Redis hash per kind (`<prefix>:state:<kind>`), field = record id, value = JSON.

    Uses the synchronous client on purpose: writes are single HSETs of small documents, and a
    synchronous store keeps the agents' read/modify/persist steps free of interleaving awaits.
    """

    def __init__(self, url: str = "redis://localhost:6379/0", prefix: str = "remediator"):
        import redis  # optional dependency

        self._redis = redis.Redis.from_url(url, decode_responses=True)
        self._prefix = prefix

    def _key(self, kind: str) -> str:
        return f"{self._prefix}:state:{kind}"

    def put(self, kind: str, key: str, doc: str) -> None:
        self._redis.hset(self._key(kind), key, doc)

    def load(self, kind: str) -> dict[str, str]:
        return self._redis.hgetall(self._key(kind))

    def close(self) -> None:
        self._redis.close()
