"""Git working copies that the platform owns: one clone per monitored service.

Agents diagnose, test and branch in a service's working copy. A long-running platform cannot ask a
human to prepare one, so it clones the configured repository itself and brings the clone back to
the tip of its base branch on every start. Branches with fixes stay in the clone.
"""
from __future__ import annotations

import logging
import os
import subprocess
from pathlib import PurePosixPath

from pydantic import BaseModel, ConfigDict, Field, field_validator

log = logging.getLogger(__name__)


class CheckoutError(RuntimeError):
    """A service's source could not be fetched."""


class GitSource(BaseModel):
    """Where a service's code lives. Credentials belong in git's credential helper, not in `url`."""
    model_config = ConfigDict(extra="forbid")
    url: str = Field(min_length=1)
    branch: str = Field(default="main", pattern=r"^[A-Za-z0-9_][A-Za-z0-9._/-]*$")
    subdir: str = "."  # the service's root inside a monorepo

    @field_validator("subdir")
    @classmethod
    def _inside(cls, v: str) -> str:
        if PurePosixPath(v).is_absolute() or ".." in PurePosixPath(v).parts:
            raise ValueError("subdir must be a path inside the repository")
        return v


def _git(repo: str, *args: str, timeout_s: float = 300) -> str:
    try:
        proc = subprocess.run(["git", "-C", repo, *args], capture_output=True, text=True, timeout=timeout_s,
                              env={**os.environ, "GIT_TERMINAL_PROMPT": "0"})  # fail, do not ask for a password
    except subprocess.TimeoutExpired:
        raise CheckoutError(f"git {args[0]} did not finish within {timeout_s:g}s") from None
    if proc.returncode != 0:
        raise CheckoutError(f"git {args[0]} failed: {proc.stderr.strip()[-500:]}")
    return proc.stdout.strip()


def sync(source: GitSource, dest: str) -> str:
    """Clone `source` into `dest`, or bring an existing clone back to the tip of its branch.

    Returns the service's root. `dest` must belong to the platform alone: uncommitted changes, which
    a process killed halfway through a commit leaves behind, are discarded. Call it only while no
    agent is running. If the remote cannot be reached, an existing clone is used as it is.
    """
    os.makedirs(dest, exist_ok=True)
    if not os.path.isdir(os.path.join(dest, ".git")):
        _git(dest, "init", "-q")
    lock = os.path.join(dest, ".git", "index.lock")
    if os.path.exists(lock):  # left by a killed git; nothing else uses this clone
        os.unlink(lock)
    has_origin = "origin" in _git(dest, "remote").split()
    if has_origin and _git(dest, "remote", "get-url", "origin") != source.url:
        # Never fall back to a commit of the repository that was configured before.
        _git(dest, "remote", "remove", "origin")
        has_origin = False
    if not has_origin:
        _git(dest, "remote", "add", "origin", source.url)
    tip = f"refs/remotes/origin/{source.branch}"
    try:
        _git(dest, "fetch", "-q", "origin", f"+refs/heads/{source.branch}:{tip}")
    except CheckoutError as exc:
        try:
            _git(dest, "rev-parse", "--verify", "-q", tip)
        except CheckoutError:
            raise exc from None
        log.warning("cannot refresh %s, so an older copy of the source is used: %s", dest, exc)
    _git(dest, "checkout", "-q", "-f", "--no-track", "-B", source.branch, tip)
    _git(dest, "clean", "-q", "-fd", "-e", ".remediator")  # keeps dry-run pull requests
    root = os.path.normpath(os.path.join(dest, source.subdir))
    if not os.path.isdir(root):
        raise CheckoutError(f"{source.subdir!r} is not a directory on branch {source.branch!r}")
    return root
