"""The platform's own clones of the services' source."""
import os
import subprocess

import pytest
from pydantic import ValidationError

from remediator.checkout import CheckoutError, GitSource, sync


def git(repo, *args):
    return subprocess.run(["git", "-C", str(repo), "-c", "user.name=t", "-c", "user.email=t@example.com", *args],
                          check=True, capture_output=True, text=True).stdout.strip()


def commit(repo, text):
    (repo / "svc" / "app.py").write_text(text)
    git(repo, "add", "-A")
    git(repo, "commit", "-q", "-m", text)


@pytest.fixture
def origin(tmp_path):
    repo = tmp_path / "origin"
    (repo / "svc").mkdir(parents=True)
    git(repo, "init", "-q", "-b", "main")
    commit(repo, "v1")
    return repo


def source(origin, **kw):
    return GitSource(url=str(origin), **{"subdir": "svc", **kw})


def read(root):
    with open(os.path.join(root, "app.py")) as f:
        return f.read()


def test_clones_and_follows_the_branch(origin, tmp_path):
    dest = tmp_path / "clone"
    root = sync(source(origin), str(dest))
    assert root == str(dest / "svc") and read(root) == "v1"
    commit(origin, "v2")
    assert read(sync(source(origin), str(dest))) == "v2"


def test_a_crash_during_a_commit_is_cleaned_up_and_finished_work_is_kept(origin, tmp_path):
    dest = tmp_path / "clone"
    root = sync(source(origin), str(dest))
    git(dest, "checkout", "-q", "-b", "remediation/INC-1")
    commit(dest, "the fix")
    fix = git(dest, "rev-parse", "HEAD")
    # A second fix was being written when the process died, with git's lock held.
    git(dest, "checkout", "-q", "-b", "remediation/INC-2")
    (dest / "svc" / "app.py").write_text("half a fix")
    (dest / "svc" / "stray.py").write_text("")
    (dest / "svc" / ".remediator").mkdir()
    (dest / "svc" / ".remediator" / "pr.md").write_text("dry run")
    (dest / ".git" / "index.lock").write_text("")

    assert read(sync(source(origin), str(dest))) == "v1"
    assert git(dest, "rev-parse", "--abbrev-ref", "HEAD") == "main"
    assert not os.path.exists(os.path.join(root, "stray.py"))
    assert os.path.exists(os.path.join(root, ".remediator", "pr.md"))
    assert git(dest, "rev-parse", "remediation/INC-1") == fix


def test_an_unreachable_remote_leaves_an_existing_clone_usable(origin, tmp_path, caplog):
    dest = tmp_path / "clone"
    sync(source(origin), str(dest))
    origin.rename(tmp_path / "gone")
    assert read(sync(source(origin), str(dest))) == "v1"
    assert "older copy" in caplog.text
    with pytest.raises(CheckoutError, match="fetch failed"):
        sync(source(origin), str(tmp_path / "fresh"))


def test_never_falls_back_to_a_previously_configured_repository(origin, tmp_path):
    dest = tmp_path / "clone"
    sync(source(origin), str(dest))
    with pytest.raises(CheckoutError, match="fetch failed"):
        sync(source(tmp_path / "other"), str(dest))


@pytest.mark.parametrize("subdir", ["/etc", "../x", "a/../../x"])
def test_subdir_stays_inside_the_repository(subdir):
    with pytest.raises(ValidationError, match="inside the repository"):
        GitSource(url="u", subdir=subdir)


def test_missing_subdir_and_branch(origin, tmp_path):
    with pytest.raises(CheckoutError, match="not a directory"):
        sync(source(origin, subdir="nope"), str(tmp_path / "a"))
    with pytest.raises(CheckoutError, match="fetch failed"):
        sync(source(origin, branch="nope"), str(tmp_path / "b"))
