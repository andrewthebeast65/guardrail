"""Verifies a patch in a fresh sandbox: regression test passes and the full suite stays green."""
from __future__ import annotations

from .. import patching
from ..events import Event, Patch, Topics
from .base import Agent


class VerifyAgent(Agent):
    name = "verify"
    subscriptions = (Topics.FIX_PROPOSED,)

    async def handle(self, event: Event) -> None:
        inc = self.ctx.incidents.transition(event.incident_id, "verifying")
        target = self.ctx.target(inc.service)
        patch = Patch.model_validate(event.payload["patch"])
        test_path, test_src = inc.context["repro_test_path"], inc.context["repro_test"]
        vpol = self.ctx.policy.policy.verification
        targets = [] if vpol.require_full_suite_pass else [test_path]
        result = await self.blocking(target.sandbox.run_tests, targets, {test_path: test_src}, patch)
        if result.infra_error:  # not the patch's fault: do not spend a fix attempt on it
            return await self.escalate(inc.id, f"sandbox unavailable: {result.infra_error}", event)
        self.ctx.incidents.note(inc.id, "verification run", passed=result.passed, rc=result.returncode)
        if not result.passed:
            return await self.emit(Topics.FIX_REJECTED, inc.id, {"output": result.output, "patch": patch.model_dump()},
                                   event)
        diff = patching.unified_diff(target.repo_root, patch)
        self.ctx.incidents.update_context(inc.id, patch=patch.model_dump(), diff=diff,
                                         test_output=result.output[-3000:])
        await self.emit(Topics.FIX_VERIFIED, inc.id, {"patch": patch.model_dump(), "diff": diff,
                                                      "test_output": result.output[-3000:]}, event)
