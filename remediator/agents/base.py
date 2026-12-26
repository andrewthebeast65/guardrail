from __future__ import annotations

import asyncio
import os
from dataclasses import dataclass
from typing import Any

from ..approvals import ApprovalService
from ..bus import EventBus
from ..events import Event, Topics
from ..incidents import IncidentStore
from ..policy import PolicyEngine
from ..reasoner import Reasoner
from ..sandbox import Sandbox
from ..service_client import ServiceClient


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
    github_repo: str | None = None  # "owner/name"; None means dry-run PRs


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

    def read_sources(self, paths: list[str]) -> dict[str, str]:
        out = {}
        for rel in paths:
            full = os.path.realpath(os.path.join(self.ctx.repo_root, rel))
            if full.startswith(os.path.realpath(self.ctx.repo_root) + os.sep) and os.path.isfile(full):
                with open(full) as f:
                    out[rel] = f.read()
        return out

    @staticmethod
    async def blocking(fn, *args, **kwargs):
        return await asyncio.to_thread(fn, *args, **kwargs)
