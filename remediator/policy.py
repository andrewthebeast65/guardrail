"""Policy guardrails. Every agent action and every patch passes through here."""
from __future__ import annotations

import fnmatch
import os
import time
from typing import Literal

import yaml
from pydantic import BaseModel, Field, model_validator

from . import patching
from .events import Patch


class RepoPolicy(BaseModel):
    allowed_paths: list[str] = ["app/**"]
    protected_paths: list[str] = ["tests/**", "**/secrets*", "**/.env*", ".github/**", "infra/**"]
    regression_test_dir: str = "tests/regression"


class PatchPolicy(BaseModel):
    max_files: int = 3
    max_lines_changed: int = 40
    forbidden_patterns: list[str] = ["os.system", "subprocess", "eval(", "exec(", "__import__",
                                     "except Exception: pass", "pytest.mark.skip"]


class VerificationPolicy(BaseModel):
    require_repro_fails_before: bool = True
    require_repro_passes_after: bool = True
    require_full_suite_pass: bool = True
    max_fix_attempts: int = 2


class RateLimits(BaseModel):
    max_prs_per_hour: int = 3
    max_open_incidents: int = 5
    max_rollbacks_per_hour: int = 2


class RecoveryPolicy(BaseModel):
    resume_on_start: bool = True
    max_resumes: int = 2  # per incident; past this a restart escalates instead of re-driving


class CanaryPolicy(BaseModel):
    """How a restored release must behave before its rollback counts as a success; see agents/canary.py."""
    window_s: float = Field(default=30, gt=0)      # clean for this long, without a gap
    interval_s: float = Field(default=5, gt=0)
    min_requests: int = Field(default=20, ge=1)    # a check with less traffic proves nothing
    max_failed_checks: int = Field(default=3, ge=1)
    timeout_s: float = 300                         # then the result is inconclusive

    @model_validator(mode="after")
    def _window_fits(self) -> "CanaryPolicy":
        if self.timeout_s <= self.window_s:
            raise ValueError("canary.timeout_s must be longer than canary.window_s, or no canary can pass")
        return self


class CorrelationPolicy(BaseModel):
    """When an incident counts as another service's failure passed on; see agents/correlation.py."""
    hold_s: float = Field(default=15, ge=0)       # wait this long for the dependency's own incident
    active_s: float = Field(default=300, gt=0)    # older than this, an incident explains nothing new
    recovery_s: float = Field(default=90, gt=0)   # after the cause is fixed, the caller must be clean by then


class Policy(BaseModel):
    autonomy: Literal["observe", "propose", "act_with_approval"] = "act_with_approval"
    allowed_actions: list[str] = ["open_pr", "rollback"]
    forbidden_actions: list[str] = ["merge_pr", "deploy", "force_push", "delete_branch", "scale_down"]
    approval_required: list[str] = ["open_pr", "rollback"]
    approval_timeout_s: int = 3600
    approval_reminder_s: int = Field(default=900, ge=0)  # remind this long before expiry; 0 turns it off
    allow_bot_approvers: bool = False
    repo: RepoPolicy = Field(default_factory=RepoPolicy)
    patch: PatchPolicy = Field(default_factory=PatchPolicy)
    verification: VerificationPolicy = Field(default_factory=VerificationPolicy)
    rate_limits: RateLimits = Field(default_factory=RateLimits)
    canary: CanaryPolicy = Field(default_factory=CanaryPolicy)
    correlation: CorrelationPolicy = Field(default_factory=CorrelationPolicy)
    recovery: RecoveryPolicy = Field(default_factory=RecoveryPolicy)

    @classmethod
    def load(cls, path: str) -> "Policy":
        with open(path) as f:
            return cls.model_validate(yaml.safe_load(f) or {})


class Decision(BaseModel):
    allowed: bool
    requires_approval: bool = False
    reasons: list[str] = []


def _match(path: str, globs: list[str]) -> bool:
    return any(fnmatch.fnmatch(path, g) for g in globs)


class PolicyEngine:
    def __init__(self, policy: Policy):
        self.policy = policy
        self._history: dict[str, list[float]] = {}

    def check_patch(self, repo_root: str, patch: Patch) -> Decision:
        p, reasons = self.policy, []
        if not patch.edits:
            reasons.append("patch is empty")
        files = {e.path for e in patch.edits}
        if len(files) > p.patch.max_files:
            reasons.append(f"touches {len(files)} files, limit {p.patch.max_files}")
        for e in patch.edits:
            if _match(e.path, p.repo.protected_paths):
                reasons.append(f"{e.path} is protected")
            elif not _match(e.path, p.repo.allowed_paths):
                reasons.append(f"{e.path} is outside allowed paths")
            for pat in p.patch.forbidden_patterns:
                if pat in e.replace and pat not in e.search:
                    reasons.append(f"{e.path} introduces forbidden pattern {pat!r}")
        try:
            n = patching.lines_changed(repo_root, patch)
            if n > p.patch.max_lines_changed:
                reasons.append(f"{n} lines changed, limit {p.patch.max_lines_changed}")
        except patching.PatchError as exc:
            reasons.append(f"patch does not apply: {exc}")
        return Decision(allowed=not reasons, reasons=reasons)

    def check_regression_test(self, repo_root: str, rel_path: str) -> Decision:
        """A regression test may only be added as a new file under the regression dir."""
        reasons = []
        if not rel_path.startswith(self.policy.repo.regression_test_dir.rstrip("/") + "/"):
            reasons.append(f"regression test must live under {self.policy.repo.regression_test_dir}")
        if os.path.exists(os.path.join(repo_root, rel_path)):
            reasons.append(f"{rel_path} already exists; existing tests are never modified")
        return Decision(allowed=not reasons, reasons=reasons)

    def check_action(self, action: str, open_incidents: int = 0) -> Decision:
        p, reasons = self.policy, []
        if action in p.forbidden_actions:
            reasons.append(f"action {action!r} is forbidden")
        elif action not in p.allowed_actions:
            reasons.append(f"action {action!r} is not in the allow list")
        if p.autonomy == "observe":
            reasons.append("autonomy is 'observe': no actions allowed")
        limit = {"open_pr": p.rate_limits.max_prs_per_hour,
                 "rollback": p.rate_limits.max_rollbacks_per_hour}.get(action)
        if limit is not None and self._count_last_hour(action) >= limit:
            reasons.append(f"rate limit: {limit} {action} per hour")
        return Decision(allowed=not reasons, reasons=reasons,
                        requires_approval=action in p.approval_required or p.autonomy == "propose")

    def check_new_incident(self, open_incidents: int) -> Decision:
        lim = self.policy.rate_limits.max_open_incidents
        if open_incidents >= lim:
            return Decision(allowed=False, reasons=[f"{open_incidents} open incidents, limit {lim}"])
        return Decision(allowed=True)

    def record(self, action: str) -> None:
        self._history.setdefault(action, []).append(time.time())

    def _count_last_hour(self, action: str) -> int:
        cutoff = time.time() - 3600
        return sum(1 for t in self._history.get(action, []) if t >= cutoff)
