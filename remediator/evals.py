"""Scores a reasoner against recorded incidents whose correct handling is known.

    python -m remediator.evals                        # the rules engine
    python -m remediator.evals --reasoner claude      # Claude; calls the API
    python -m remediator.evals --record               # record the incidents again

A case is `evals/cases/<name>.yaml`: how to break the demo service (`setup`), what a good answer
looks like (`expect`) and a `holdout` test. Its incident, `evals/recordings/<name>.json`, is not
written by hand: `--record` breaks a copy of the service, sends it the traffic, and keeps what the
real monitor and triage agents make of the telemetry.

The reasoner gets what it would get in production and its answer takes the same path: the repro
must fail in the sandbox, the patch must pass policy and the full suite, and a failed attempt is
retried with its output. On top of that the patched service must pass the holdout test. The
reasoner never sees that test, so it catches a patch that satisfies its own repro but is wrong.
"""
from __future__ import annotations

import argparse
import ast
import asyncio
import contextlib
import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field

from . import patching
from .agents import Context, MonitorAgent, TriageAgent
from .agents.base import read_sources
from .agents.diagnosis import incident_files
from .agents.monitor import Thresholds
from .approvals import ApprovalService
from .bus import InMemoryBus
from .events import Diagnosis, FileEdit, Patch
from .incidents import Incident, IncidentStore
from .policy import Policy, PolicyEngine
from .reasoner import ClaudeReasoner, Reasoner, RuleReasoner
from .sandbox import Sandbox

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SERVICE_SRC = os.path.join(ROOT, "demo_service")
EVALS_DIR = os.path.join(ROOT, "evals")
HOLDOUT_PATH = "tests/regression/test_holdout.py"
# These module docstrings explain the planted bugs to people. A reasoner must not read the answer.
SPOILERS = ("app/pricing.py", "app/inventory.py")

Check = Literal["category", "action", "files", "cause", "repro", "fix"]
CHECKS: tuple[Check, ...] = ("category", "action", "files", "cause", "repro", "fix")


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid")


class Request(_Strict):
    path: str
    body: dict[str, Any]
    repeat: int = Field(default=1, ge=1)


class Setup(_Strict):
    edits: list[FileEdit] = []       # on top of the demo service: the bug, when it has to be added
    requests: list[Request]          # faults and deploys as well as traffic, in order


class Expect(_Strict):
    kind: str                        # what the monitor must call the incident
    category: list[str]              # any of these
    action: list[str]                # any of these
    files: list[str] = []            # all of these, or the fix stage never sees the code to change
    cause: list[list[str]] = []      # one term of each group must appear in the summary or root cause
    fix: Literal["required", "optional"] = "required"  # optional: finding no fix is a fair answer


class Case(_Strict):
    name: str
    description: str
    setup: Setup
    expect: Expect
    holdout: str | None = None              # pytest file; fails on the broken service
    reference_fix: list[FileEdit] = []      # proof that a fix exists, where the rules engine has none
    known_gaps: dict[str, list[Check]] = {}  # reasoner name -> checks it is known to fail

    @property
    def fixable(self) -> bool:
        return "code_fix" in self.expect.action


class CaseResult(BaseModel):
    case: str
    checks: dict[Check, bool | None] = {}   # None: does not apply to this case or this answer
    known_gaps: list[Check] = []
    detail: dict[str, str] = {}             # why a check failed
    diagnosis: Diagnosis | None = None
    patch: Patch | None = None
    error: str | None = None                # the reasoner or the sandbox broke; nothing was graded
    duration_s: float = 0.0

    def status(self, check: Check) -> str:
        """pass, FAIL, gap (failed, as documented), STALE (documented as a gap, but passed) or -"""
        ok = self.checks.get(check)
        if ok is None:
            return "-"
        if check in self.known_gaps:
            return "STALE" if ok else "gap"
        return "pass" if ok else "FAIL"

    @property
    def ok(self) -> bool:
        return self.error is None and not any(self.status(c) in ("FAIL", "STALE") for c in CHECKS)


class EvalError(RuntimeError):
    pass


# -- cases ------------------------------------------------------------------------------------

def load_cases(names: list[str] | None = None, root: str = EVALS_DIR) -> list[Case]:
    folder = os.path.join(root, "cases")
    found = {f.removesuffix(".yaml") for f in os.listdir(folder) if f.endswith(".yaml")}
    if unknown := set(names or []) - found:
        raise EvalError(f"no such case: {', '.join(sorted(unknown))}")
    cases = []
    for name in sorted(names or found):
        with open(os.path.join(folder, f"{name}.yaml")) as f:
            cases.append(Case(name=name, **yaml.safe_load(f)))
    return cases


def _recording_path(case: Case, root: str) -> str:
    return os.path.join(root, "recordings", f"{case.name}.json")


def load_incident(case: Case, root: str = EVALS_DIR) -> Incident:
    try:
        with open(_recording_path(case, root)) as f:
            return Incident.model_validate_json(f.read())
    except FileNotFoundError:
        raise EvalError(f"{case.name} has no recording; run python -m remediator.evals --record "
                        f"--case {case.name}") from None


def _without_docstring(source: str) -> str:
    first = ast.parse(source).body[0]
    if not (isinstance(first, ast.Expr) and isinstance(first.value, ast.Constant) and isinstance(first.value.value, str)):
        return source
    lines = source.splitlines(keepends=True)
    return "".join(lines[:first.lineno - 1] + lines[first.end_lineno:])


@contextlib.contextmanager
def broken_service(case: Case) -> Iterator[str]:
    """A throwaway copy of the demo service with the case's bug in it."""
    with tempfile.TemporaryDirectory(prefix="remediator-eval-") as tmp:
        repo = os.path.join(tmp, "repo")
        shutil.copytree(SERVICE_SRC, repo, ignore=shutil.ignore_patterns("__pycache__", ".pytest_cache"))
        for rel in SPOILERS:
            path = os.path.join(repo, rel)
            with open(path) as f:
                source = f.read()
            with open(path, "w") as f:
                f.write(_without_docstring(source))
        patching.apply(repo, Patch(summary="", rationale="", edits=case.setup.edits))
        yield repo


# -- recording --------------------------------------------------------------------------------

_DRIVE = """
import json, sys
from fastapi.testclient import TestClient
from app.main import app
client = TestClient(app)
for r in json.load(sys.stdin):
    for _ in range(r["repeat"]):
        client.post(r["path"], json=r["body"])
print(json.dumps({p: client.get(p).json() for p in ("/internal/metrics", "/internal/errors", "/internal/traces")}))
"""


class _Telemetry:
    """Answers the monitor with telemetry captured from the broken service."""
    name = "checkout"

    def __init__(self, answers: dict[str, Any]):
        self.answers = answers

    def get(self, path: str) -> Any:
        return self.answers[path.split("?")[0]]

    def post(self, path: str, body: dict) -> Any:
        raise EvalError("a recording cannot be acted on")


def record(case: Case) -> Incident:
    """Break the service, send the traffic, and let the monitor and triage agents open the incident."""
    with broken_service(case) as repo:
        # A process of its own: the service keeps its state, and its code, in modules.
        proc = subprocess.run([sys.executable, "-c", _DRIVE], cwd=repo, text=True, capture_output=True, timeout=120,
                              env={"PATH": os.environ.get("PATH", ""), "PYTHONPATH": repo, "PYTHONDONTWRITEBYTECODE": "1"},
                              input=json.dumps([r.model_dump() for r in case.setup.requests]))
        if proc.returncode:
            raise EvalError(f"{case.name}: the service did not run: {proc.stderr[-2000:]}")
        [inc] = asyncio.run(_open_incidents(_Telemetry(json.loads(proc.stdout)), repo, case))
    # Stable across recordings, and it must not give the case away.
    inc.id = "inc-" + hashlib.sha256(case.name.encode()).hexdigest()[:8]
    return inc


async def _open_incidents(service: _Telemetry, repo: str, case: Case) -> list[Incident]:
    policy, bus = Policy(), InMemoryBus()
    ctx = Context(bus=bus, policy=PolicyEngine(policy), incidents=IncidentStore(),
                  approvals=ApprovalService(bus, policy), reasoner=RuleReasoner(), sandbox=Sandbox(repo),
                  service=service, repo_root=repo)
    TriageAgent(ctx).register()
    await bus.start()
    try:
        await MonitorAgent(ctx, Thresholds(min_requests=5, p95_ms=400)).check_once()
        await bus.drain()
    finally:
        await bus.stop()
    incidents = ctx.incidents.all()
    if [i.kind for i in incidents] != [case.expect.kind]:
        raise EvalError(f"{case.name}: expected one {case.expect.kind}, the monitor saw {[i.kind for i in incidents]}")
    return incidents


def save_recording(case: Case, inc: Incident, root: str = EVALS_DIR) -> None:
    path = _recording_path(case, root)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w") as f:
        f.write(inc.model_dump_json(indent=2) + "\n")


# -- grading ----------------------------------------------------------------------------------

class _NoFallback:
    """In production Claude falls back to the rules engine. Here that would score the wrong one."""
    name = "none"

    def diagnose(self, *_: Any) -> Diagnosis:
        raise EvalError("the model gave no diagnosis; see the log")

    def propose_fix(self, *_: Any) -> Patch | None:
        raise EvalError("the model gave no fix; see the log")


def eval_reasoner(kind: str, model: str | None = None) -> Reasoner:
    if kind == "claude":
        return ClaudeReasoner(fallback=_NoFallback(), **({"model": model} if model else {}))
    return RuleReasoner()


def run_case(case: Case, incident: Incident, reasoner: Reasoner, policy: Policy | None = None,
             sandbox_runner: str = "local") -> CaseResult:
    res = CaseResult(case=case.name, known_gaps=case.known_gaps.get(reasoner.name, []))
    start = time.monotonic()
    try:
        with broken_service(case) as repo:
            _grade(case, incident.model_copy(deep=True), reasoner, PolicyEngine(policy or Policy()),
                   Sandbox(repo, runner=sandbox_runner), res)
    except Exception as exc:  # one broken case must not lose the results of the others
        res.checks, res.error = {}, f"{type(exc).__name__}: {exc}"
    res.duration_s = round(time.monotonic() - start, 1)
    return res


def _grade(case: Case, inc: Incident, reasoner: Reasoner, policy: PolicyEngine, sandbox: Sandbox,
           res: CaseResult) -> None:
    want, repo = case.expect, sandbox.repo_root
    dx = reasoner.diagnose(inc.model_dump(), read_sources(repo, incident_files(inc.context)))
    res.diagnosis = dx

    def grade(check: Check, ok: bool, why: str) -> bool:
        res.checks[check] = ok
        if not ok:
            res.detail[check] = why
        return ok

    grade("category", dx.category in want.category, f"{dx.category}, expected {' or '.join(want.category)}")
    acted_right = grade("action", dx.recommended_action in want.action,
                        f"{dx.recommended_action}, expected {' or '.join(want.action)}")
    if want.files:
        missing = sorted(set(want.files) - set(dx.suspected_files))
        grade("files", not missing, f"does not suspect {', '.join(missing)}")
    if want.cause:
        text = f"{dx.summary}\n{dx.root_cause}".lower()
        absent = [g for g in want.cause if not any(term.lower() in text for term in g)]
        grade("cause", not absent, "does not mention " + ", ".join(" or ".join(g) for g in absent))
    if dx.recommended_action != "code_fix" or not acted_right:
        return  # nothing to fix, or already wrong: the action check says which

    test_path = f"{policy.policy.repo.regression_test_dir}/test_{inc.id.replace('-', '_')}.py"
    if not dx.repro_test:
        grade("repro", False, "no repro test")
        return
    repro = _run(sandbox, [test_path], {test_path: dx.repro_test})
    if not grade("repro", repro.tests_failed, f"did not fail cleanly on the broken service:\n{repro.output[-1500:]}"):
        return
    inc.context.update(diagnosis=dx.model_dump(), repro_test_path=test_path, repro_test=dx.repro_test,
                       repro_output=repro.output[-4000:], repro_returncode=repro.returncode)
    why = _fix(case, inc, dx, reasoner, policy, sandbox, repro.output, res)
    if why == NO_FIX and want.fix == "optional":
        return
    grade("fix", why is None, why or "")


NO_FIX = "no fix proposed"


def _fix(case: Case, inc: Incident, dx: Diagnosis, reasoner: Reasoner, policy: PolicyEngine, sandbox: Sandbox,
         repro_output: str, res: CaseResult) -> str | None:
    """The fix and verify stages, then the holdout test. Returns what went wrong, or None."""
    tests = {inc.context["repro_test_path"]: inc.context["repro_test"]}
    sources = read_sources(sandbox.repo_root, dx.suspected_files)
    feedback, why = None, NO_FIX
    for attempt in range(policy.policy.verification.max_fix_attempts):
        inc.fix_attempts = attempt + 1
        patch = reasoner.propose_fix(inc.model_dump(), dx, sources, "" if feedback else repro_output, feedback)
        if patch is None:
            return why
        res.patch = patch
        decision = policy.check_patch(sandbox.repo_root, patch)
        if not decision.allowed:
            return "blocked by policy: " + "; ".join(decision.reasons)
        verified = _run(sandbox, None, tests, patch)
        if verified.passed:
            if case.holdout is None:
                return None
            held = _run(sandbox, [HOLDOUT_PATH], {HOLDOUT_PATH: case.holdout}, patch)
            return None if held.passed else f"passed verification but not the holdout test:\n{held.output[-1500:]}"
        feedback, why = verified.output, f"failed verification:\n{verified.output[-1500:]}"
    return why


def _run(sandbox: Sandbox, targets: list[str] | None, files: dict[str, str], patch: Patch | None = None):
    result = sandbox.run_tests(targets, files, patch)
    if result.infra_error:
        raise EvalError(f"sandbox unavailable: {result.infra_error}")
    return result


def run_cases(cases: list[Case], reasoner: Reasoner, policy: Policy | None = None, sandbox_runner: str = "local",
              jobs: int = 4, root: str = EVALS_DIR) -> list[CaseResult]:
    incidents = [load_incident(c, root) for c in cases]
    with ThreadPoolExecutor(max_workers=jobs) as pool:
        return list(pool.map(lambda c, i: run_case(c, i, reasoner, policy, sandbox_runner), cases, incidents))


# -- report -----------------------------------------------------------------------------------

def score(results: list[CaseResult]) -> tuple[int, int]:
    """(checks passed, checks graded). Known gaps count as failures: they are gaps, not excuses."""
    graded = [ok for r in results for ok in r.checks.values() if ok is not None]
    return sum(graded), len(graded)


def render(results: list[CaseResult]) -> str:
    width = max([len(r.case) for r in results] + [4])
    lines = [f"{'case':{width}}  " + "  ".join(f"{c:8}" for c in CHECKS) + "   time"]
    for r in results:
        cells = "ERROR" if r.error else "  ".join(f"{r.status(c):8}" for c in CHECKS)
        lines.append(f"{r.case:{width}}  {cells:{10 * len(CHECKS) - 2}}  {r.duration_s:4.1f}s")
    for r in results:
        if r.error:
            lines.append(f"\n{r.case}: {r.error}")
        for c in CHECKS:
            if r.status(c) in ("FAIL", "gap"):
                lines.append(f"\n{r.case}: {c} ({r.status(c)}): {r.detail.get(c, '')}")
            elif r.status(c) == "STALE":
                lines.append(f"\n{r.case}: {c} passes now; remove it from known_gaps in the case file")
    passed, graded = score(results)
    errors = sum(r.error is not None for r in results)
    lines.append(f"\n{passed}/{graded} checks passed in {len(results) - errors} cases"
                 + (f"; {errors} not graded" if errors else ""))
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--reasoner", choices=["rules", "claude"], default="rules")
    p.add_argument("--model", default=None, help="Claude model id (default: the platform's)")
    p.add_argument("--case", action="append", metavar="NAME", help="only this case; repeatable")
    p.add_argument("--sandbox", choices=["local", "docker"], default="local")
    p.add_argument("--jobs", type=int, default=4, help="cases graded or recorded at the same time")
    p.add_argument("--json", metavar="FILE", help="also write the full results, with diagnoses and patches")
    p.add_argument("--record", action="store_true", help="record the incidents again instead of grading")
    args = p.parse_args(argv)
    try:
        cases = load_cases(args.case)
        if args.record:
            with ThreadPoolExecutor(max_workers=args.jobs) as pool:
                for case, inc in zip(cases, pool.map(record, cases)):
                    save_recording(case, inc)
                    print(f"recorded {case.name}")
            return 0
        Sandbox(SERVICE_SRC, runner=args.sandbox).preflight()
        reasoner = eval_reasoner(args.reasoner, args.model)
        policy = Policy.load(os.path.join(ROOT, "policy.yaml"))
        results = run_cases(cases, reasoner, policy, args.sandbox, args.jobs)
    except RuntimeError as exc:  # EvalError, SandboxUnavailable
        print(f"error: {exc}", file=sys.stderr)
        return 2
    print(render(results))
    if args.json:
        passed, graded = score(results)
        report = {"reasoner": reasoner.name, "model": getattr(reasoner, "model", None), "passed": passed,
                  "graded": graded, "cases": [r.model_dump() for r in results]}
        with open(args.json, "w") as f:
            json.dump(report, f, indent=2)
    return 0 if all(r.ok for r in results) else 1


if __name__ == "__main__":
    sys.exit(main())
