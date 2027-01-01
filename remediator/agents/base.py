from __future__ import annotations

import asyncio
import logging
import os
from dataclasses import dataclass, field
from typing import Any

from ..approvals import ApprovalService
from ..bus import EventBus
from ..dependencies import ObservedCalls
from ..events import Event, Topics
from ..incidents import IncidentStore
from ..policy import PolicyEngine
from ..reasoner import Reasoner
from ..sandbox import Sandbox
from ..service_client import ServiceClient

log = logging.getLogger(__name__)


@dataclass
class Target:
    """One monitored service, and where its code is fixed."""
    service: ServiceClient
    repo_root: str
    sandbox: Sandbox
    github_repo: str | None = None  # "owner/name"; None means dry-run PRs


class UnknownService(LookupError):
    """An incident names a service that this platform does not monitor."""


@dataclass
class Context:
    bus: EventBus
    policy: PolicyEngine
    incidents: IncidentStore
    approvals: ApprovalService
    reasoner: Reasoner
    sandbox: Sandbox
    service: ServiceClient
    repo_root: str
    github_repo: str | None = None
    # `service` to `github_repo` above are the primary service. The other monitored ones, by name:
    peers: dict[str, Target] = field(default_factory=dict)
    dependencies: dict[str, frozenset[str]] = field(default_factory=dict)  # service -> services it calls
    calls: ObservedCalls = field(default_factory=ObservedCalls)  # the same, as seen in traces

    def target(self, service: str) -> Target:
        """The service to act on. Raises rather than fall back to the primary one: an incident must
        never roll back or patch a service other than its own."""
        if service == self.service.name:
            return Target(self.service, self.repo_root, self.sandbox, self.github_repo)
        try:
            return self.peers[service]
        except KeyError:
            raise UnknownService(f"service {service!r} is not monitored by this platform") from None

    def targets(self) -> list[Target]:
        return [self.target(self.service.name), *self.peers.values()]

    def monitors(self, service: str) -> bool:
        return service == self.service.name or service in self.peers


def read_sources(repo_root: str, paths: list[str]) -> dict[str, str]:
    """Contents of the given repo-relative files; paths that leave the repo or do not exist are skipped."""
    out = {}
    root = os.path.realpath(repo_root)
    for rel in paths:
        full = os.path.realpath(os.path.join(root, rel))
        if full.startswith(root + os.sep) and os.path.isfile(full):
            with open(full) as f:
                out[rel] = f.read()
    return out


class Agent:
    name = "agent"
    subscriptions: tuple[str, ...] = ()
    observer = False  # True for an agent that only watches; see EventBus.subscribe

    def __init__(self, ctx: Context):
        self.ctx = ctx

    def register(self) -> None:
        for topic in self.subscriptions:
            self.ctx.bus.subscribe(topic, self.name, self.handle, observer=self.observer)

    async def handle(self, event: Event) -> None:  # pragma: no cover - overridden
        raise NotImplementedError

    async def emit(self, topic: str, incident_id: str | None, payload: dict[str, Any],
                   cause: Event | None = None) -> Event:
        ev = Event(topic=topic, source=self.name, incident_id=incident_id,
                   causation_id=cause.event_id if cause else None, payload=payload)
        await self.ctx.bus.publish(ev)
        return ev

    async def escalate(self, incident_id: str, reason: str, cause: Event | None = None, **extra) -> None:
        self.ctx.incidents.transition(incident_id, "escalated", reason=reason)
        await self.emit(Topics.ESCALATED, incident_id, {"reason": reason, **extra}, cause)

    @staticmethod
    async def blocking(fn, *args, **kwargs):
        return await asyncio.to_thread(fn, *args, **kwargs)


class PollingAgent(Agent):
    """An agent driven by a timer instead of events: runs `check_once` every `interval_s`."""

    def __init__(self, ctx: Context, interval_s: float):
        super().__init__(ctx)
        self.interval_s = interval_s
        self._task: asyncio.Task | None = None

    async def check_once(self) -> None:  # pragma: no cover - overridden
        raise NotImplementedError

    async def _loop(self) -> None:
        while True:
            try:
                await self.check_once()
            except Exception:
                log.exception("%s check failed", self.name)
            await asyncio.sleep(self.interval_s)

    def start(self) -> None:
        self._task = asyncio.create_task(self._loop())

    async def stop(self) -> None:
        if self._task:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
