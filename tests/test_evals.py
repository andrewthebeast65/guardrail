"""The reasoner eval set: the cases are sound, the grader catches bad answers, the rules engine keeps its score."""
import json
import os

import pytest

from remediator import evals
from remediator.agents.base import read_sources
from remediator.events import Diagnosis, FileEdit, Patch
from remediator.policy import Policy, PolicyEngine
from remediator.reasoner import RuleReasoner
from remediator.sandbox import Sandbox

CASES = {c.name: c for c in evals.load_cases()}
each_case = pytest.mark.parametrize("case", CASES.values(), ids=CASES)


# -- the cases --------------------------------------------------------------------------------

@each_case
def test_recording_matches_the_service(case):
    """Fails when the demo service changed under a recording: run `python -m remediator.evals --record`."""
    inc = evals.load_incident(case)
    assert inc.kind == case.expect.kind and case.name not in inc.model_dump_json()
    with evals.broken_service(case) as repo:
        lines = {p: s.splitlines() for p, s in read_sources(repo, ["app/main.py", *evals.incident_files(inc.context)]).items()}
        for frame in [f for e in inc.context["errors"] for f in e["frames"]]:
            assert lines[frame["file"]][frame["line"] - 1].strip() == frame["code"]
        n1 = (inc.context["spans"] or {}).get("n_plus_one")
        if n1:
            assert f"{n1['client_function']}(" in lines[n1["file"]][n1["line"] - 1]
        assert not any("remediation demo" in line for f in lines.values() for line in f)


@pytest.mark.parametrize("case", [c for c in CASES.values() if c.fixable], ids=lambda c: c.name)
def test_holdout_fails_on_the_broken_service_and_can_be_satisfied(case):
    files = {evals.HOLDOUT_PATH: case.holdout}
    with evals.broken_service(case) as repo:
        sandbox = Sandbox(repo)
        assert sandbox.run_tests([evals.HOLDOUT_PATH], files).tests_failed
        if case.reference_fix:
            patch = Patch(summary="", rationale="", edits=case.reference_fix)
            assert PolicyEngine(Policy()).check_patch(repo, patch).allowed
            assert sandbox.run_tests(None, files, patch).passed
        else:  # then the rules engine's fix is the proof
            assert case.expect.fix == "optional" or "fix" not in case.known_gaps.get("rules", [])


def test_recording_again_gives_the_same_incident():
    case = CASES["zero-split"]
    old, new = evals.load_incident(case), evals.record(case)
    assert (new.id, new.signature, new.severity) == (old.id, old.signature, old.severity)
    [a, b] = [[(e["type"], e["message"], e["request"], e["frames"]) for e in i.context["errors"]] for i in (old, new)]
    assert a == b


def test_rules_engine_keeps_its_score(tmp_path, capsys):
    out = tmp_path / "report.json"
    assert evals.main(["--json", str(out)]) == 0, capsys.readouterr().out
    report = json.loads(out.read_text())
    assert report["reasoner"] == "rules" and len(report["cases"]) == len(CASES)
    # A new gap has to be written down in the case file, and shows up here as a lower score.
    assert report["graded"] - report["passed"] == sum(len(c.known_gaps.get("rules", [])) for c in CASES.values())


# -- the grader -------------------------------------------------------------------------------

class Scripted(RuleReasoner):
    """The rules engine with some of its answers replaced."""
    name = "scripted"

    def __init__(self, patches=(), **diagnosis):
        self.patches, self.changes, self.feedback = list(patches), diagnosis, []

    def diagnose(self, incident, sources):
        return super().diagnose(incident, sources).model_copy(update=self.changes)

    def propose_fix(self, incident, diagnosis, sources, repro_output, feedback):
        self.feedback.append(feedback)
        return self.patches.pop(0) if self.patches else None


def patch(search, replace, path="app/pricing.py"):
    return Patch(summary="s", rationale="r", edits=[FileEdit(path=path, search=search, replace=replace)])


LOOKUP = "    cents = SHIPPING[method]\n"
GOOD = patch(LOOKUP, "    cents = SHIPPING.get(method)\n")
WRONG = patch(LOOKUP, "    if method not in SHIPPING:\n        raise InvalidInput('unknown shipping')\n" + LOOKUP)
USELESS = patch(LOOKUP, "    method = method.strip()\n" + LOOKUP)


def run(name, reasoner):
    return evals.run_case(CASES[name], evals.load_incident(CASES[name]), reasoner)


def test_a_fix_that_only_satisfies_its_own_repro_fails():
    res = run("unhandled-none-branch", Scripted([WRONG]))
    assert res.checks["repro"] and not res.checks["fix"] and not res.ok
    assert "not the holdout" in res.detail["fix"]


def test_a_failed_attempt_is_retried_with_its_output():
    reasoner = Scripted([USELESS, GOOD])
    assert run("unhandled-none-branch", reasoner).ok
    assert reasoner.feedback[0] is None and "no_server_error" in reasoner.feedback[1]

    reasoner = Scripted([USELESS] * 3)
    res = run("unhandled-none-branch", reasoner)
    assert len(reasoner.feedback) == 2 and "failed verification" in res.detail["fix"]


def test_a_patch_that_policy_blocks_fails():
    sabotage = patch("def test_no_coupon", "def no_coupon", path="tests/test_pricing.py")
    res = run("missing-catalog-row", Scripted([sabotage]))  # although no fix at all would be fine here
    assert not res.checks["fix"] and "protected" in res.detail["fix"]


def test_wrong_answers_fail_their_check():
    res = run("database-outage", Scripted(category="code_bug", recommended_action="code_fix", root_cause="?", summary="?"))
    assert res.checks == {"category": False, "action": False, "cause": False}  # no credit for a repro or a fix

    res = run("unknown-coupon", Scripted(suspected_files=[], repro_test="def test_x():\n    pass\n"))
    assert res.checks == {"category": True, "action": True, "files": False, "cause": True, "repro": False}
    assert run("unknown-coupon", Scripted(repro_test=None)).detail == {"repro": "no repro test"}


def test_known_gaps_are_reported_and_must_stay_accurate():
    case = CASES["undeclared-zip"]
    reasoner = Scripted()
    reasoner.name = "rules"
    inc = evals.load_incident(case)
    res = evals.run_case(case, inc, reasoner)
    assert res.ok and res.status("fix") == "gap" and evals.score([res]) == (5, 6)
    reasoner.patches = [Patch(summary="", rationale="", edits=case.reference_fix)]
    res = evals.run_case(case, inc, reasoner)
    assert not res.ok and res.status("fix") == "STALE" and "remove it from known_gaps" in evals.render([res])


def test_claude_is_not_scored_on_the_rules_engines_answers(monkeypatch):
    pytest.importorskip("anthropic")
    monkeypatch.setenv("ANTHROPIC_API_KEY", "test")
    reasoner = evals.eval_reasoner("claude", model="some-model")
    assert reasoner.model == "some-model"

    def fail(*_):
        raise RuntimeError("model declined")

    monkeypatch.setattr(reasoner, "_ask", fail)
    res = run("unknown-coupon", reasoner)
    assert "gave no diagnosis" in res.error and res.checks == {} and not res.ok
    assert "1 not graded" in evals.render([res])


def test_unknown_case_is_an_error(capsys):
    assert evals.main(["--case", "nope"]) == 2
    assert "no such case: nope" in capsys.readouterr().err


def test_every_recording_has_a_case():
    recorded = {f.removesuffix(".json") for f in os.listdir(os.path.join(evals.EVALS_DIR, "recordings"))}
    assert recorded == set(CASES)
