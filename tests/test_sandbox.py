"""Sandbox behaviour that needs no Docker daemon: how failures of the sandbox itself are reported."""
import asyncio
import subprocess

import pytest

from remediator import sandbox as sandbox_mod
from remediator.events import Topics
from remediator.sandbox import Sandbox, SandboxResult, SandboxUnavailable

from .test_e2e import make, send, topics

DOWN = SandboxResult(returncode=125, output="", duration_s=0, infra_error="docker is down")


def fake_run(monkeypatch, handler):
    """Route the sandbox's subprocess calls to `handler`; returns the list of commands it saw."""
    calls = []

    def run(cmd, **kw):
        calls.append(cmd)
        return handler(cmd, **kw)

    monkeypatch.setattr(sandbox_mod.subprocess, "run", run)
    return calls


def test_local_timeout_is_reported_with_partial_output(tmp_path):
    (tmp_path / "test_slow.py").write_text(
        "import sys, time\ndef test_slow():\n    sys.__stdout__.write('caf\\u00e9')\n"
        "    sys.__stdout__.flush()\n    time.sleep(60)\n")
    result = Sandbox(str(tmp_path), timeout_s=3).run_tests(["-s"])
    assert result.returncode == 124 and not result.passed and not result.tests_failed
    assert result.infra_error is None
    assert "timeout after 3s" in result.output and "b'" not in result.output


def test_infra_error_is_never_a_test_result():
    for rc in (0, 1):
        result = SandboxResult(returncode=rc, output="", duration_s=0, infra_error="x")
        assert not result.passed and not result.tests_failed


@pytest.mark.parametrize("rc,infra", [(125, True), (126, True), (127, True), (1, False), (137, False)])
def test_docker_start_failures_are_infra_errors(tmp_path, monkeypatch, rc, infra):
    fake_run(monkeypatch, lambda cmd, **kw: subprocess.CompletedProcess(cmd, rc, "", "boom"))
    result = Sandbox(str(tmp_path), runner="docker").run_tests()
    assert (result.infra_error is not None) is infra
    assert result.tests_failed is (rc == 1)


def test_docker_timeout_removes_the_container(tmp_path, monkeypatch):
    def handler(cmd, **kw):
        if cmd[1] == "run":
            raise subprocess.TimeoutExpired(cmd, kw["timeout"], output=b"partial")
        return subprocess.CompletedProcess(cmd, 0, "", "")

    calls = fake_run(monkeypatch, handler)
    result = Sandbox(str(tmp_path), runner="docker").run_tests()
    assert result.returncode == 124 and "partial" in result.output
    run, rm = calls
    assert rm == ["docker", "rm", "-f", run[run.index("--name") + 1]]


def test_missing_docker_cli(tmp_path, monkeypatch):
    def handler(cmd, **kw):
        raise FileNotFoundError(2, "No such file or directory", "docker")

    fake_run(monkeypatch, handler)
    sbx = Sandbox(str(tmp_path), runner="docker")
    assert "docker" in sbx.run_tests().infra_error
    with pytest.raises(SandboxUnavailable, match="not installed"):
        sbx.preflight()


def test_platform_refuses_to_start_without_the_image(repo, service, monkeypatch):
    p = make(repo, service)
    p.ctx.sandbox.runner = "docker"
    fake_run(monkeypatch, lambda cmd, **kw: subprocess.CompletedProcess(cmd, 1, "", "No such image"))
    with pytest.raises(SandboxUnavailable, match="docker compose build sandbox-image"):
        asyncio.run(p.start(poll=False))


def run_incident(p, service):
    async def run():
        await p.start(poll=False)
        send(service, 6, "WINTER25")
        await p.monitor.check_once()
        await p.ctx.bus.drain()
        await p.stop()

    asyncio.run(run())
    [inc] = p.ctx.incidents.all()
    assert inc.state == "escalated"
    assert "sandbox unavailable: docker is down" in str(inc.timeline[-1])
    assert not p.ctx.approvals.pending()
    return inc


def test_sandbox_down_during_repro_escalates(repo, service, monkeypatch):
    p = make(repo, service)
    monkeypatch.setattr(p.ctx.sandbox, "run_tests", lambda *a, **kw: DOWN)
    inc = run_incident(p, service)
    assert inc.fix_attempts == 0 and Topics.REPRO not in topics(p)


def test_sandbox_down_during_verify_does_not_blame_the_patch(repo, service, monkeypatch):
    p = make(repo, service)
    real = p.ctx.sandbox.run_tests
    monkeypatch.setattr(p.ctx.sandbox, "run_tests",
                        lambda targets, files, patch=None: DOWN if patch else real(targets, files))
    inc = run_incident(p, service)
    assert inc.fix_attempts == 1 and Topics.FIX_REJECTED not in topics(p)
