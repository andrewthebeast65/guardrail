from remediator.events import FileEdit, Patch
from remediator.policy import Policy, PolicyEngine


def engine(**kw):
    return PolicyEngine(Policy(**kw))


def test_allows_small_patch_in_app(repo):
    p = Patch(summary="s", rationale="r",
              edits=[FileEdit(path="app/pricing.py", search="TAX_RATE_PCT = 8", replace="TAX_RATE_PCT = 8  # pct")])
    assert engine().check_patch(repo, p).allowed


def test_blocks_test_edits_and_forbidden_patterns(repo):
    p = Patch(summary="s", rationale="r", edits=[
        FileEdit(path="tests/test_pricing.py", search="import pytest", replace="import pytest  # x"),
        FileEdit(path="app/pricing.py", search="TAX_RATE_PCT = 8", replace="import os; os.system('x')"),
    ])
    d = engine().check_patch(repo, p)
    assert not d.allowed
    assert any("protected" in r for r in d.reasons)
    assert any("forbidden pattern" in r for r in d.reasons)


def test_blocks_path_escape_and_non_applying_patch(repo):
    p = Patch(summary="s", rationale="r", edits=[FileEdit(path="app/../../etc/x", search="", replace="x")])
    assert not engine().check_patch(repo, p).allowed
    p = Patch(summary="s", rationale="r", edits=[FileEdit(path="app/pricing.py", search="nope", replace="x")])
    assert any("does not apply" in r for r in engine().check_patch(repo, p).reasons)


def test_size_limit(repo):
    big = "\n".join(f"X{i} = {i}" for i in range(50)) + "\n"
    p = Patch(summary="s", rationale="r", edits=[FileEdit(path="app/extra.py", search="", replace=big)])
    assert any("lines changed" in r for r in engine().check_patch(repo, p).reasons)


def test_actions_forbidden_observe_and_rate_limited():
    e = engine()
    assert not e.check_action("merge_pr").allowed
    assert e.check_action("open_pr").requires_approval
    assert not engine(autonomy="observe").check_action("open_pr").allowed
    for _ in range(3):
        e.record("open_pr")
    assert any("rate limit" in r for r in e.check_action("open_pr").reasons)


def test_regression_test_location(repo):
    e = engine()
    assert e.check_regression_test(repo, "tests/regression/test_x.py").allowed
    assert not e.check_regression_test(repo, "tests/test_pricing.py").allowed
