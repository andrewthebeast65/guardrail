"""The Docker sandbox against a real daemon: isolation holds, and the pipeline works inside it.

Skipped when Docker or the image is missing, unless REMEDIATOR_REQUIRE_DOCKER is set (CI sets it).
Build the image with `docker compose build sandbox-image`.
"""
import asyncio
import os
import subprocess
import textwrap

import pytest

from remediator.sandbox import Sandbox, SandboxUnavailable

from .test_e2e import make, send


@pytest.fixture(scope="module", autouse=True)
def docker_ready():
    try:
        Sandbox(".", runner="docker").preflight()
    except SandboxUnavailable as exc:
        if os.environ.get("REMEDIATOR_REQUIRE_DOCKER"):
            pytest.fail(str(exc))
        pytest.skip(str(exc))


def run_in_sandbox(tmp_path, body, **kw):
    src = tmp_path / "src"
    src.mkdir()
    return Sandbox(str(src), runner="docker", **kw).run_tests(
        extra_files={"test_probe.py": textwrap.dedent(body)})


def test_isolation(tmp_path):
    """Each probe passes only if the container denies the operation."""
    result = run_in_sandbox(tmp_path, f"""
        import os, pathlib, socket
        import pytest

        def test_only_loopback_exists():
            assert [name for _, name in socket.if_nameindex() if name != "lo"
                    and pathlib.Path(f"/sys/class/net/{{name}}/operstate").read_text().strip() == "up"] == []
            with pytest.raises(OSError):
                socket.create_connection(("1.1.1.1", 53), timeout=3)

        def test_root_filesystem_is_read_only():
            with open("/proc/mounts") as f:
                [opts] = [line.split()[3].split(",") for line in f if line.split()[1] == "/"]
            assert "ro" in opts
            for path in ("/usr/x", "/x", "/var/x"):
                with pytest.raises(OSError):
                    open(path, "w")

        def test_no_privileges():
            status = dict(line.split(":", 1) for line in open("/proc/self/status"))
            assert int(status["CapEff"], 16) == int(status["CapBnd"], 16) == 0
            assert status["NoNewPrivs"].strip() == "1"
            assert os.getuid() == {os.getuid()}

        def test_host_is_not_visible():
            assert not os.path.exists("/var/run/docker.sock")
            assert not os.path.exists({str(tmp_path)!r})

        def test_scratch_space_is_writable():
            pathlib.Path("/tmp/x").write_text("ok")
            pathlib.Path("/work/x").write_text("ok")
    """)
    assert result.passed, result.output
    assert "5 passed" in result.output


def test_environment_does_not_leak(tmp_path, monkeypatch):
    monkeypatch.setenv("REMEDIATOR_PROBE_SECRET", "hunter2")
    result = run_in_sandbox(tmp_path, """
        import os
        def test_env():
            assert "hunter2" not in os.environ.values()
    """)
    assert result.passed, result.output


def test_memory_limit_is_enforced(tmp_path):
    result = run_in_sandbox(tmp_path, """
        def test_hog():
            blocks = [bytearray(64 * 1024 * 1024) for _ in range(16)]
            for b in blocks:
                b[::4096] = b"x" * len(b[::4096])
    """)
    assert not result.passed and result.infra_error is None
    assert result.returncode == 137  # OOM-killed


def test_failing_test_is_a_test_failure(tmp_path):
    result = run_in_sandbox(tmp_path, "def test_no(): assert False\n")
    assert result.tests_failed and result.infra_error is None


def test_timeout_leaves_no_container(tmp_path, monkeypatch):
    names = []
    real = Sandbox._docker_cmd
    monkeypatch.setattr(Sandbox, "_docker_cmd",
                        lambda self, name, *a: names.append(name) or real(self, name, *a))
    result = run_in_sandbox(tmp_path, """
        import time
        def test_slow():
            time.sleep(300)
    """, timeout_s=5)
    assert result.returncode == 124
    [name] = names
    left = subprocess.run(["docker", "ps", "-aq", "--filter", f"name={name}"],
                          capture_output=True, text=True, check=True).stdout
    assert left == ""


def test_missing_image_is_an_infra_error(tmp_path):
    result = run_in_sandbox(tmp_path, "def test_ok(): pass\n", docker_image="remediator-no-such-image:latest")
    assert result.infra_error and not result.passed and not result.tests_failed


def test_bug_to_verified_pr(repo, service):
    """Reproduce, fix and verify a real incident with every test run inside the container."""
    async def run():
        p = make(repo, service)
        p.ctx.sandbox.runner = "docker"
        await p.start(poll=False)
        send(service, 6, "WINTER25")
        await p.monitor.check_once()
        await p.ctx.bus.drain()
        [apr] = p.ctx.approvals.pending()
        await p.ctx.approvals.decide(apr.id, True, "alice")
        await p.ctx.bus.drain()
        await p.stop()
        return p

    [inc] = asyncio.run(run()).ctx.incidents.all()
    assert inc.state == "pr_opened"
    assert inc.context["repro_returncode"] == 1
