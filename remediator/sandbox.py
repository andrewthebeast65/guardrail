"""Isolated test execution against a throwaway copy of the target repository.

`local` runs pytest in a temp copy with a scrubbed environment and a dead
proxy (best-effort network block). `docker` adds real isolation: no network,
read-only root, CPU/memory/pid limits.
"""
from __future__ import annotations

import os
import shutil
import subprocess
import sys
import tempfile
import time

from pydantic import BaseModel

from . import patching
from .events import Patch

IGNORE = shutil.ignore_patterns(".git", "__pycache__", ".pytest_cache", "*.pyc", ".remediator")


class SandboxResult(BaseModel):
    returncode: int
    output: str
    duration_s: float

    @property
    def passed(self) -> bool:
        return self.returncode == 0

    @property
    def tests_failed(self) -> bool:
        """pytest exit code 1 = tests ran and some failed (as opposed to 2+ = errors)."""
        return self.returncode == 1


class Sandbox:
    def __init__(self, repo_root: str, runner: str = "local", timeout_s: int = 120,
                 docker_image: str = "remediator-sandbox:latest"):
        self.repo_root = repo_root
        self.runner = runner
        self.timeout_s = timeout_s
        self.docker_image = docker_image

    def run_tests(self, targets: list[str] | None = None, extra_files: dict[str, str] | None = None,
                  patch: Patch | None = None) -> SandboxResult:
        with tempfile.TemporaryDirectory(prefix="remediator-sbx-") as tmp:
            work = os.path.join(tmp, "repo")
            shutil.copytree(self.repo_root, work, ignore=IGNORE)
            for rel, content in (extra_files or {}).items():
                full = os.path.join(work, rel)
                os.makedirs(os.path.dirname(full), exist_ok=True)
                with open(full, "w") as f:
                    f.write(content)
            if patch is not None:
                try:
                    patching.apply(work, patch)
                except patching.PatchError as exc:
                    return SandboxResult(returncode=3, output=f"patch failed to apply: {exc}", duration_s=0)
            args = ["-m", "pytest", "-q", "-p", "no:cacheprovider", *(targets or [])]
            start = time.time()
            try:
                proc = self._run(work, tmp, args)
                rc, out = proc.returncode, proc.stdout + proc.stderr
            except subprocess.TimeoutExpired as exc:
                rc, out = 124, f"timeout after {self.timeout_s}s\n{exc.stdout or ''}"
            return SandboxResult(returncode=rc, output=out[-8000:], duration_s=round(time.time() - start, 2))

    def _run(self, work: str, tmp: str, args: list[str]) -> subprocess.CompletedProcess:
        if self.runner == "docker":
            cmd = ["docker", "run", "--rm", "--network", "none", "--read-only",
                   "--tmpfs", "/tmp", "--cpus", "1", "--memory", "512m", "--pids-limit", "256",
                   "-v", f"{work}:/work:rw", "-w", "/work", "-e", "PYTHONPATH=/work",
                   "-e", "PYTHONDONTWRITEBYTECODE=1", self.docker_image, "python", *args]
            return subprocess.run(cmd, capture_output=True, text=True, timeout=self.timeout_s)
        env = {"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "PYTHONPATH": work, "HOME": tmp,
               "PYTHONDONTWRITEBYTECODE": "1",
               "HTTP_PROXY": "http://127.0.0.1:9", "HTTPS_PROXY": "http://127.0.0.1:9",
               "http_proxy": "http://127.0.0.1:9", "https_proxy": "http://127.0.0.1:9"}
        return subprocess.run([sys.executable, *args], cwd=work, env=env, capture_output=True,
                              text=True, timeout=self.timeout_s)
