"""Reproduces a diagnosed bug in the sandbox before anyone tries to fix it."""
from __future__ import annotations

from ..events import Diagnosis, Event, Topics
from .base import Agent


class ReproAgent(Agent):
    name = "repro"
    subscriptions = (Topics.DIAGNOSIS,)

    async def handle(self, event: Event) -> None:
        dx = Diagnosis.model_validate(event.payload)
        if dx.recommended_action != "code_fix" or not dx.repro_test:
            return
        inc = self.ctx.incidents.transition(event.incident_id, "reproducing")
        target = self.ctx.target(inc.service)
        test_path = f"{self.ctx.policy.policy.repo.regression_test_dir}/test_{inc.id.replace('-', '_')}.py"
        gate = self.ctx.policy.check_regression_test(target.repo_root, test_path)
        if not gate.allowed:
            await self.emit(Topics.POLICY_VIOLATION, inc.id, {"stage": "repro", "reasons": gate.reasons}, event)
            return await self.escalate(inc.id, "; ".join(gate.reasons), event)
        result = await self.blocking(target.sandbox.run_tests, [test_path], {test_path: dx.repro_test})
        if result.infra_error:
            return await self.escalate(inc.id, f"sandbox unavailable: {result.infra_error}", event)
        reproduced = result.tests_failed
        self.ctx.incidents.update_context(inc.id, repro_test_path=test_path, repro_test=dx.repro_test,
                                         repro_output=result.output[-4000:], repro_returncode=result.returncode)
        self.ctx.incidents.note(inc.id, "repro run", reproduced=reproduced, rc=result.returncode)
        payload = {"reproduced": reproduced, "test_path": test_path, "output": result.output,
                   "returncode": result.returncode}
        await self.emit(Topics.REPRO, inc.id, payload, event)
        if not reproduced and self.ctx.policy.policy.verification.require_repro_fails_before:
            await self.escalate(inc.id, "could not reproduce in sandbox (repro test did not fail cleanly)",
                                event, output=result.output[-2000:])
