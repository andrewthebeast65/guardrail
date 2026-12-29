"""Wires the bus, guardrails and agents into one running platform."""
from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass, field
from typing import TypeVar

from .agents import (ApprovalWatcher, CanaryAgent, Context, DiagnosisAgent, FixAgent, GateAgent, MonitorAgent, PRAgent,
                     ReproAgent, RollbackAgent, TriageAgent, VerifyAgent)
from .agents.monitor import Thresholds
from .agents.notifier import NotifierAgent
from .approvals import ApprovalService
from .audit import AuditLog
from .bus import EventBus, InMemoryBus, RedisStreamsBus
from .incidents import IncidentStore
from .metrics import MetricsSource
from .notify import Channel
from .policy import Policy, PolicyEngine
from .reasoner import Reasoner, make_reasoner
from .recovery import Resume, resume_incidents
from .sandbox import Sandbox
from .service_client import ServiceClient
from .state import RedisStateBackend, StateBackend


T = TypeVar("T")


@dataclass
class Platform:
    ctx: Context
    monitor: MonitorAgent
    approval_watcher: ApprovalWatcher
    canary: CanaryAgent
    agents: list
    resumed: list[Resume] = field(default_factory=list)
    _loop: asyncio.AbstractEventLoop | None = field(default=None, repr=False)

    async def call(self, fn: Callable[[], Awaitable[T]]) -> T:
        """Await `fn()` on the event loop the platform runs on, from any loop or thread.

        The control plane may be served from its own thread. The bus belongs to the platform's loop
        (its Redis connections cannot be used from another one), so a decision published from the
        serving loop could be saved as approved and then never reach the agent that acts on it.
        """
        loop = self._loop
        if loop is None or loop is asyncio.get_running_loop():
            return await fn()

        async def run() -> T:
            return await fn()

        # Shielded: a client that hangs up must not cancel a decision between saving and publishing.
        return await asyncio.shield(asyncio.wrap_future(asyncio.run_coroutine_threadsafe(run(), loop)))

    async def start(self, poll: bool = True, resume: bool | None = None) -> None:
        """Start consuming. With `resume` (default: policy `recovery.resume_on_start`), incidents a
        previous run left mid-pipeline are re-driven or escalated; see `recovery.py`.
        With `poll=False` the monitor, the approval watcher and the canary do not run on their own
        timers; call their `check_once` instead.
        Raises `SandboxUnavailable` before consuming anything if the sandbox cannot run."""
        await asyncio.to_thread(self.ctx.sandbox.preflight)
        for a in self.agents:
            a.register()
        if resume is None:
            resume = self.ctx.policy.policy.recovery.resume_on_start
        # Ask the bus what it will re-deliver before it starts consuming, so nothing runs twice.
        in_flight = await self.ctx.bus.in_flight_incidents() if resume else set()
        self._loop = asyncio.get_running_loop()
        await self.ctx.bus.start()
        if resume:
            self.resumed = await resume_incidents(self.ctx, in_flight)
        if poll:
            self.monitor.start()
            self.approval_watcher.start()
            self.canary.start()

    async def stop(self) -> None:
        self._loop = None
        await self.canary.stop()
        await self.approval_watcher.stop()
        await self.monitor.stop()
        await self.ctx.bus.stop()


def build(service: ServiceClient, repo_root: str, policy: Policy | None = None, bus: EventBus | None = None,
          reasoner: Reasoner | None = None, sandbox_runner: str = "local", redis_url: str | None = None,
          audit_path: str | None = None, thresholds: Thresholds | None = None, poll_interval_s: float = 2.0,
          github_repo: str | None = None, state: StateBackend | None = None,
          redis_prefix: str = "remediator", metrics: MetricsSource | None = None,
          notify: Sequence[Channel] = (), control_url: str | None = None) -> Platform:
    """Assemble a platform. With `redis_url`, the bus, incident/approval state and learned
    baselines live in Redis (unless `bus` or `state` are given explicitly), so a restart picks up where it left off.
    `metrics` is where the monitor reads health from (default: the service's `/internal/metrics`;
    see `metrics.PrometheusMetricsSource`). `notify` lists the channels that hear about approval
    requests and escalations (default: none; see `notify.channels_from_env`), and `control_url` is
    the control plane's address as people reach it, used for links in those messages."""
    policy = policy or Policy()
    audit = AuditLog(audit_path)
    if bus is None:
        bus = RedisStreamsBus(redis_url, audit=audit, prefix=redis_prefix) if redis_url else InMemoryBus(audit)
    if state is None and redis_url:
        state = RedisStateBackend(redis_url, prefix=redis_prefix)
    ctx = Context(bus=bus, policy=PolicyEngine(policy), incidents=IncidentStore(state),
                  approvals=ApprovalService(bus, policy, state), reasoner=reasoner or make_reasoner(),
                  sandbox=Sandbox(repo_root, runner=sandbox_runner), service=service, repo_root=repo_root,
                  github_repo=github_repo)
    agents = [TriageAgent(ctx), DiagnosisAgent(ctx), ReproAgent(ctx), FixAgent(ctx), VerifyAgent(ctx),
              GateAgent(ctx), PRAgent(ctx), RollbackAgent(ctx)]
    if notify:
        agents.append(NotifierAgent(ctx, notify, control_url))
    monitor = MonitorAgent(ctx, thresholds, poll_interval_s, metrics, state=state)
    return Platform(ctx=ctx, agents=agents, approval_watcher=ApprovalWatcher(ctx), monitor=monitor,
                    canary=CanaryAgent(ctx, monitor))
