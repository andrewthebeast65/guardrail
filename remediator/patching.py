"""Apply search/replace patches to a working tree and summarize them as diffs."""
from __future__ import annotations

import difflib
import os

from .events import Patch


class PatchError(Exception):
    pass


def _safe_path(root: str, rel: str) -> str:
    full = os.path.realpath(os.path.join(root, rel))
    if not full.startswith(os.path.realpath(root) + os.sep):
        raise PatchError(f"path escapes repository: {rel}")
    return full


def preview(root: str, patch: Patch) -> dict[str, tuple[str | None, str]]:
    """Return {path: (old_text_or_None, new_text)} without touching disk."""
    out: dict[str, tuple[str | None, str]] = {}
    for edit in patch.edits:
        full = _safe_path(root, edit.path)
        old = out[edit.path][1] if edit.path in out else (open(full).read() if os.path.exists(full) else None)
        if edit.search == "":
            if old is not None:
                raise PatchError(f"create of existing file: {edit.path}")
            new = edit.replace
        else:
            if old is None:
                raise PatchError(f"no such file: {edit.path}")
            count = old.count(edit.search)
            if count != 1:
                raise PatchError(f"search text found {count} times in {edit.path}, expected exactly 1")
            new = old.replace(edit.search, edit.replace)
        first_old = out[edit.path][0] if edit.path in out else old
        out[edit.path] = (first_old, new)
    return out


def apply(root: str, patch: Patch) -> list[str]:
    changes = preview(root, patch)
    for rel, (_, new) in changes.items():
        full = _safe_path(root, rel)
        os.makedirs(os.path.dirname(full), exist_ok=True)
        with open(full, "w") as f:
            f.write(new)
    return list(changes)


def unified_diff(root: str, patch: Patch) -> str:
    parts = []
    for rel, (old, new) in preview(root, patch).items():
        parts.extend(difflib.unified_diff((old or "").splitlines(True), new.splitlines(True),
                                          fromfile=f"a/{rel}" if old is not None else "/dev/null",
                                          tofile=f"b/{rel}"))
    return "".join(parts)


def lines_changed(root: str, patch: Patch) -> int:
    return sum(1 for line in unified_diff(root, patch).splitlines()
               if line[:1] in "+-" and not line.startswith(("+++", "---")))
