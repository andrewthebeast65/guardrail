"""Watches the clock on approval requests: reminds approvers, and escalates when nobody decides."""
from __future__ import annotations

import asyncio
import logging

from .base import Agent

log = logging.getLogger(__name__)


class ApprovalWatcher(Agent):
    """Driven by a timer, not by events, because a request that nobody answers produces none.

    It never decides anything: an expired request stays expired, and its action is not run.
    """
    name = "approval-watcher"

    def __init__(self, ctx, interval_s: float = 5.0):
        super().__init__(ctx)
        self.interval_s = interval_s
        self._task: asyncio.Task | None = None

    async def check_once(self) -> None:
        # Expiry is read from the stored state rather than from the moment it happens: any reader of
        # the approvals can be the one that marks a request expired, and so can a previous process.
        for inc in self.ctx.incidents.all():
            if inc.state != "awaiting_approval":
                continue
            reqs = self.ctx.approvals.for_incident(inc.id)
            if reqs and reqs[-1].status == "expired":
                req = reqs[-1]
                minutes = (req.expires_at - req.created_at) / 60
                await self.escalate(inc.id, f"approval {req.id} for {req.action} expired after {minutes:.0f} min "
                                            "without a decision", approval_id=req.id)
        for req in self.ctx.approvals.reminders_due():
            if req.status == "pending":  # may have been decided while an earlier reminder was published
                await self.ctx.approvals.remind(req, source=self.name)

    async def _loop(self) -> None:
        while True:
            try:
                await self.check_once()
            except Exception:
                log.exception("approval check failed")
            await asyncio.sleep(self.interval_s)

    def start(self) -> None:
        self._task = asyncio.create_task(self._loop())

    async def stop(self) -> None:
        if self._task:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
