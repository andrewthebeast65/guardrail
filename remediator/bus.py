"""Event bus: an interface with in-memory and Redis Streams implementations.

Each (topic, group) pair is a consumer group: every group gets every event on
the topic, and within a group each event is handled once.
"""
from __future__ import annotations

import asyncio
import json
import logging
import socket
from abc import ABC, abstractmethod
from typing import Awaitable, Callable

from .audit import AuditLog
from .events import Event, Topics

log = logging.getLogger(__name__)
Handler = Callable[[Event], Awaitable[None]]


class EventBus(ABC):
    def __init__(self, audit: AuditLog | None = None):
        self.audit = audit or AuditLog()
        self._subs: list[tuple[str, str, Handler]] = []

    def subscribe(self, topic: str, group: str, handler: Handler) -> None:
        self._subs.append((topic, group, handler))

    async def publish(self, event: Event) -> None:
        self.audit.write("event", **event.model_dump())
        await self._publish(event)

    async def _dispatch(self, event: Event, group: str, handler: Handler) -> None:
        try:
            await handler(event)
        except Exception as exc:  # never let one bad handler kill the consumer loop
            log.exception("handler %s failed on %s", group, event.topic)
            if event.topic != Topics.DEAD_LETTER:
                await self.publish(Event(topic=Topics.DEAD_LETTER, source=group,
                                         incident_id=event.incident_id, causation_id=event.event_id,
                                         payload={"error": repr(exc), "event": event.model_dump()}))

    @abstractmethod
    async def _publish(self, event: Event) -> None: ...

    @abstractmethod
    async def start(self) -> None: ...

    @abstractmethod
    async def stop(self) -> None: ...


class InMemoryBus(EventBus):
    def __init__(self, audit: AuditLog | None = None):
        super().__init__(audit)
        self._queues: dict[tuple[str, str], asyncio.Queue] = {}
        self._tasks: list[asyncio.Task] = []

    def subscribe(self, topic: str, group: str, handler: Handler) -> None:
        super().subscribe(topic, group, handler)
        self._queues[(topic, group)] = asyncio.Queue()

    async def _publish(self, event: Event) -> None:
        for (topic, _), q in self._queues.items():
            if topic == event.topic:
                q.put_nowait(event)

    async def _consume(self, q: asyncio.Queue, group: str, handler: Handler) -> None:
        while True:
            event = await q.get()
            try:
                await self._dispatch(event, group, handler)
            finally:
                q.task_done()

    async def start(self) -> None:
        for topic, group, handler in self._subs:
            self._tasks.append(asyncio.create_task(self._consume(self._queues[(topic, group)], group, handler)))

    async def drain(self, settle: float = 0.05) -> None:
        """Wait until every queue is empty and no handler is running (tests and demo)."""
        while True:
            for q in self._queues.values():
                await q.join()
            await asyncio.sleep(settle)
            if all(q.empty() and q._unfinished_tasks == 0 for q in self._queues.values()):  # noqa: SLF001
                return

    async def stop(self) -> None:
        for t in self._tasks:
            t.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks.clear()


class RedisStreamsBus(EventBus):
    """Durable bus on Redis Streams: XADD to publish, XREADGROUP/XACK per consumer group."""

    def __init__(self, url: str = "redis://localhost:6379/0", audit: AuditLog | None = None,
                 prefix: str = "remediator", maxlen: int = 10_000):
        super().__init__(audit)
        import redis.asyncio as redis  # optional dependency

        self._redis = redis.from_url(url, decode_responses=True)
        self._prefix = prefix
        self._maxlen = maxlen
        self._consumer = f"{socket.gethostname()}-{id(self):x}"
        self._tasks: list[asyncio.Task] = []

    def _stream(self, topic: str) -> str:
        return f"{self._prefix}:{topic}"

    async def _publish(self, event: Event) -> None:
        await self._redis.xadd(self._stream(event.topic), {"data": event.model_dump_json()},
                               maxlen=self._maxlen, approximate=True)

    async def _consume(self, topic: str, group: str, handler: Handler) -> None:
        stream = self._stream(topic)
        try:
            await self._redis.xgroup_create(stream, group, id="0", mkstream=True)
        except Exception as exc:  # BUSYGROUP: group already exists
            if "BUSYGROUP" not in str(exc):
                raise
        # First re-deliver anything this consumer left pending after a crash, then new messages.
        cursor = "0"
        while True:
            resp = await self._redis.xreadgroup(group, self._consumer, {stream: cursor}, count=10, block=1000)
            messages = resp[0][1] if resp else []
            if cursor == "0" and not messages:
                cursor = ">"
                continue
            for msg_id, fields in messages:
                event = Event.model_validate(json.loads(fields["data"]))
                await self._dispatch(event, group, handler)
                await self._redis.xack(stream, group, msg_id)

    async def start(self) -> None:
        for topic, group, handler in self._subs:
            self._tasks.append(asyncio.create_task(self._consume(topic, group, handler)))

    async def stop(self) -> None:
        for t in self._tasks:
            t.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        await self._redis.aclose()
