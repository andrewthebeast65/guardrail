"""Isolated test execution against a throwaway copy of the target repository.

`local` runs pytest in a temp copy with a scrubbed environment and a dead
proxy (best-effort network block). `docker` adds real isolation: no network,
read-only root, no capabilities, the caller's uid, CPU/memory/pid limits.

A sandbox that cannot run (Docker missing or down, image not built) says nothing
about the code under test, so it is reported as `infra_error`, never as a test result.
"""
from __future__ import annotations

import logging
import os
import shutil
import subprocess
import sys
import tempfile
import time
import uuid

from pydantic import BaseModel

from . import patching
from .events import Patch

log = logging.getLogger(__name__)

IGNORE = shutil.ignore_patterns(".git", "__pycache__", ".pytest_cache", "*.pyc", ".remediator")


# `docker run` exit codes that mean the container or its command never started.
DOCKER_START_FAILURES = {125, 126, 127}


class SandboxUnavailable(RuntimeError):
    """The sandbox itself cannot run; not a statement about the code under test."""


class SandboxResult(BaseModel):
    returncode: int
    output: str
    duration_s: float
    infra_error: str | None = None

    @property
    def passed(self) -> bool:
        return self.returncode == 0 and self.infra_error is None

    @property
    def tests_failed(self) -> bool:
        """pytest exit code 1 = tests ran and some failed (as opposed to 2+ = errors)."""
        return self.returncode == 1 and self.infra_error is None


class Sandbox:
    def __init__(self, repo_root: str, runner: str = "local", timeout_s: int = 120,
                 docker_image: str = "remediator-sandbox:latest"):
        self.repo_root = repo_root
        self.runner = runner
        self.timeout_s = timeout_s
        self.docker_image = docker_image

    def preflight(self) -> None:
        """Raise `SandboxUnavailable` if the runner cannot start, so a misconfigured platform
        fails at startup instead of on its first incident."""
        if self.runner != "docker":
            return
        try:
            proc = subprocess.run(["docker", "image", "inspect", "--format", "{{.Id}}", self.docker_image],
                                  capture_output=True, text=True, timeout=30)
        except FileNotFoundError:
            raise SandboxUnavailable("docker sandbox: the docker CLI is not installed") from None
        except subprocess.TimeoutExpired:
            raise SandboxUnavailable("docker sandbox: the Docker daemon did not answer within 30s") from None
        if proc.returncode != 0:
            raise SandboxUnavailable(
                f"docker sandbox: cannot use image {self.docker_image} ({proc.stderr.strip()}). "
                "Build it with `docker compose build sandbox-image`.")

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
            infra = None
            try:
                proc = self._run(work, tmp, args)
                rc, out = proc.returncode, proc.stdout + proc.stderr
                if self.runner == "docker" and rc in DOCKER_START_FAILURES:
                    infra = f"docker could not start the sandbox (exit {rc}): {proc.stderr.strip()[-500:]}"
            except subprocess.TimeoutExpired as exc:
                partial = exc.stdout or ""
                if isinstance(partial, bytes):  # bytes even with text=True
                    partial = partial.decode(errors="replace")
                rc, out = 124, f"timeout after {self.timeout_s}s\n{partial}"
            except FileNotFoundError as exc:
                rc, out, infra = 127, str(exc), f"sandbox runner not found: {exc.filename}"
            return SandboxResult(returncode=rc, output=out[-8000:], duration_s=round(time.time() - start, 2),
                                 infra_error=infra)

    def _run(self, work: str, tmp: str, args: list[str]) -> subprocess.CompletedProcess:
        if self.runner == "docker":
            name = f"remediator-sbx-{uuid.uuid4().hex[:12]}"
            try:
                return subprocess.run(self._docker_cmd(name, work, args), capture_output=True, text=True,
                                      timeout=self.timeout_s)
            except subprocess.TimeoutExpired:
                # Only the docker client died; the container would run on without a time limit.
                self._remove_container(name)
                raise
        env = {"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "PYTHONPATH": work, "HOME": tmp,
               "PYTHONDONTWRITEBYTECODE": "1",
               "HTTP_PROXY": "http://127.0.0.1:9", "HTTPS_PROXY": "http://127.0.0.1:9",
               "http_proxy": "http://127.0.0.1:9", "https_proxy": "http://127.0.0.1:9"}
        return subprocess.run([sys.executable, *args], cwd=work, env=env, capture_output=True,
                              text=True, timeout=self.timeout_s)

    def _docker_cmd(self, name: str, work: str, args: list[str]) -> list[str]:
        return ["docker", "run", "--rm", "--name", name,
                "--pull", "never",  # never fetch a same-named image from a public registry
                "--network", "none", "--read-only", "--tmpfs", "/tmp",
                "--cap-drop", "ALL", "--security-opt", "no-new-privileges",
                # The caller's uid: files written to /work stay removable by the platform.
                "--user", f"{os.getuid()}:{os.getgid()}",
                "--cpus", "1", "--memory", "512m", "--memory-swap", "512m", "--pids-limit", "256",
                "-v", f"{work}:/work:rw", "-w", "/work", "-e", "PYTHONPATH=/work", "-e", "HOME=/tmp",
                "-e", "PYTHONDONTWRITEBYTECODE=1", self.docker_image, "python", *args]

    @staticmethod
    def _remove_container(name: str) -> None:
        try:
            subprocess.run(["docker", "rm", "-f", name], capture_output=True, timeout=30)
        except subprocess.TimeoutExpired:
            log.error("could not remove timed-out sandbox container %s", name)
