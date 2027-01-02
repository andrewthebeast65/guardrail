"""Event bus: an interface with in-memory and Redis Streams implementations.

Each (topic, group) pair is a consumer group: every group gets every event on
the topic, and within a group each event is handled once.
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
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
        self._observers: set[tuple[str, str]] = set()
        self._tasks: list[asyncio.Task] = []  # the running consumers

    def subscribe(self, topic: str, group: str, handler: Handler, observer: bool = False) -> None:
        """`observer` marks a subscriber that only watches (e.g. the notifier). Events it has not
        handled yet do not move an incident forward, so `in_flight_incidents` ignores them."""
        self._subs.append((topic, group, handler))
        if observer:
            self._observers.add((topic, group))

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

    async def in_flight_incidents(self) -> set[str]:
        """Incidents with events the bus still holds for a non-observer subscriber (queued, unread,
        or unacked).

        Startup recovery skips these: the bus will (re)deliver their events on its own, and driving
        them a second time would run the same stage twice.
        """
        return set()

    def failure(self) -> str | None:
        """Why events are no longer consumed, or None. Handler errors do not end a consumer; losing
        Redis does, and then only a restart resumes its work."""
        for t in self._tasks:
            if t.done() and not t.cancelled():
                return f"a bus consumer stopped: {t.exception()!r}"
        return None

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

    def subscribe(self, topic: str, group: str, handler: Handler, observer: bool = False) -> None:
        super().subscribe(topic, group, handler, observer)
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

    async def in_flight_incidents(self) -> set[str]:
        # Nothing in memory survives a restart; this only sees events published before start().
        return {e.incident_id for key, q in self._queues.items() if key not in self._observers
                for e in list(q._queue) if e.incident_id}  # noqa: SLF001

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


def default_consumer_name() -> str:
    """A consumer name that is stable across restarts of the same host or pod.

    Redis tracks unacknowledged messages per consumer name. A name that changed on every start
    (the old `<host>-<object id>`) left a crashed process's messages pending forever.
    """
    return os.environ.get("REMEDIATOR_CONSUMER") or socket.gethostname()


class RedisStreamsBus(EventBus):
    """Durable bus on Redis Streams: XADD to publish, XREADGROUP/XACK per consumer group.

    Delivery is at-least-once:
    - On start a consumer first re-reads its own pending messages (stable consumer name), then
      reads new ones.
    - Every `claim_interval_s` it XAUTOCLAIMs messages that another consumer has held unacked for
      longer than `claim_idle_ms`, so work held by a dead replica is picked up by a live one.
    - A message delivered more than `max_deliveries` times is a poison message: it goes to the
      dead-letter topic and is acked instead of crash-looping its consumer.
    """

    def __init__(self, url: str = "redis://localhost:6379/0", audit: AuditLog | None = None,
                 prefix: str = "remediator", maxlen: int = 10_000, consumer: str | None = None,
                 claim_idle_ms: int = 60_000, claim_interval_s: float = 15.0, max_deliveries: int = 5,
                 block_ms: int = 1000):
        super().__init__(audit)
        import redis.asyncio as redis  # optional dependency

        self._redis = redis.from_url(url, decode_responses=True)
        self._prefix = prefix
        self._maxlen = maxlen
        self.consumer = consumer or default_consumer_name()
        self.claim_idle_ms = claim_idle_ms
        self.claim_interval_s = claim_interval_s
        self.max_deliveries = max_deliveries
        self._block_ms = block_ms

    def _stream(self, topic: str) -> str:
        return f"{self._prefix}:{topic}"

    async def _publish(self, event: Event) -> None:
        await self._redis.xadd(self._stream(event.topic), {"data": event.model_dump_json()},
                               maxlen=self._maxlen, approximate=True)

    async def _ensure_group(self, stream: str, group: str) -> None:
        try:
            await self._redis.xgroup_create(stream, group, id="0", mkstream=True)
        except Exception as exc:  # BUSYGROUP: group already exists
            if "BUSYGROUP" not in str(exc):
                raise

    async def _deliveries(self, stream: str, group: str, msg_id: str) -> int:
        info = await self._redis.xpending_range(stream, group, min=msg_id, max=msg_id, count=1)
        return info[0]["times_delivered"] if info else 1

    async def _handle(self, stream: str, group: str, handler: Handler, msg_id: str,
                      fields: dict | None, check_deliveries: bool) -> None:
        if not fields:  # trimmed from the stream while pending: nothing left to deliver
            await self._redis.xack(stream, group, msg_id)
            return
        event = Event.model_validate(json.loads(fields["data"]))
        if check_deliveries:
            n = await self._deliveries(stream, group, msg_id)
            if n > self.max_deliveries:
                log.error("poison message %s on %s/%s after %d deliveries", msg_id, stream, group, n)
                if event.topic != Topics.DEAD_LETTER:
                    await self.publish(Event(topic=Topics.DEAD_LETTER, source=group,
                                             incident_id=event.incident_id, causation_id=event.event_id,
                                             payload={"error": f"delivered {n} times without an ack",
                                                      "event": event.model_dump()}))
                await self._redis.xack(stream, group, msg_id)
                return
        await self._dispatch(event, group, handler)
        await self._redis.xack(stream, group, msg_id)

    async def claim_stale(self, topic: str, group: str, handler: Handler) -> int:
        """XAUTOCLAIM and handle messages other consumers left unacked past `claim_idle_ms`."""
        stream, start, claimed = self._stream(topic), "0-0", 0
        while True:
            resp = await self._redis.xautoclaim(stream, group, self.consumer, self.claim_idle_ms,
                                                start_id=start, count=50)
            start, messages = resp[0], resp[1]
            for msg_id, fields in messages:
                await self._handle(stream, group, handler, msg_id, fields, check_deliveries=True)
                claimed += 1
            if start in ("0-0", "0"):
                return claimed

    async def _consume(self, topic: str, group: str, handler: Handler) -> None:
        stream = self._stream(topic)
        await self._ensure_group(stream, group)
        # First re-deliver anything this consumer left pending before a crash, then new messages.
        cursor = "0"
        loop = asyncio.get_running_loop()
        next_claim = loop.time()
        while True:
            if loop.time() >= next_claim:
                await self.claim_stale(topic, group, handler)
                next_claim = loop.time() + self.claim_interval_s
            resp = await self._redis.xreadgroup(group, self.consumer, {stream: cursor}, count=10,
                                                block=self._block_ms)
            messages = resp[0][1] if resp else []
            if cursor == "0" and not messages:
                cursor = ">"
                continue
            for msg_id, fields in messages:
                await self._handle(stream, group, handler, msg_id, fields, check_deliveries=cursor == "0")

    async def in_flight_incidents(self) -> set[str]:
        ids: set[str] = set()
        for topic, group in {(t, g) for t, g, _ in self._subs} - self._observers:
            stream = self._stream(topic)
            await self._ensure_group(stream, group)
            msg_ids = [p["message_id"] for p in
                       await self._redis.xpending_range(stream, group, min="-", max="+", count=self._maxlen)]
            entries = []
            for msg_id in msg_ids:
                entries += await self._redis.xrange(stream, min=msg_id, max=msg_id)
            info = next(g for g in await self._redis.xinfo_groups(stream) if g["name"] == group)
            entries += await self._redis.xrange(stream, min=f"({info['last-delivered-id']}", max="+")
            for _, fields in entries:
                inc = json.loads(fields["data"]).get("incident_id")
                if inc:
                    ids.add(inc)
        return ids

    async def start(self) -> None:
        for topic, group, handler in self._subs:
            self._tasks.append(asyncio.create_task(self._consume(topic, group, handler)))

    async def stop(self) -> None:
        for t in self._tasks:
            t.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks.clear()
        await self._redis.aclose()
