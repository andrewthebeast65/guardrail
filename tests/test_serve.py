"""The long-running server: its config file, what it refuses to start with, and its lifecycle."""
import asyncio
import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request

import pytest
import yaml
from fastapi.testclient import TestClient

from remediator.api import create_app
from remediator.bus import RedisStreamsBus
from remediator.orchestrator import build
from remediator.policy import Policy
from remediator.reasoner import RuleReasoner
from remediator.serve import ConfigError, ServeConfig, build_platform
from remediator.service_client import TestClientServiceClient

from .conftest import ROOT


@pytest.fixture(autouse=True)
def clean_env(monkeypatch):
    for name in ("REMEDIATOR_REDIS_URL", "ANTHROPIC_API_KEY", "ANTHROPIC_AUTH_TOKEN"):
        monkeypatch.delenv(name, raising=False)


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def write(tmp_path, repo, **kw):
    shutil.copy(os.path.join(ROOT, "policy.yaml"), tmp_path / "policy.yaml")
    config = {"services": [{"name": "checkout", "url": "http://127.0.0.1:9", "path": repo}],
              "workdir": str(tmp_path / "work"), "reasoner": "rules", **kw}
    path = tmp_path / "config.yaml"
    path.write_text(yaml.safe_dump(config))
    return str(path)


def test_builds_the_configured_services(tmp_path, repo):
    services = [{"name": "checkout", "url": "http://checkout:1", "git": {"url": repo}, "github_repo": "acme/checkout"},
                {"name": "storefront", "url": "http://storefront:1", "path": repo, "depends_on": ["checkout"]}]
    p = build_platform(ServeConfig.load(write(tmp_path, repo, services=services, prometheus_url="http://prom:9090")))
    checkout, storefront = p.ctx.targets()
    assert checkout.repo_root == str(tmp_path / "work" / "repos" / "checkout") and checkout.github_repo == "acme/checkout"
    assert os.path.exists(os.path.join(checkout.repo_root, "app", "pricing.py"))
    assert storefront.repo_root == repo and p.ctx.dependencies["storefront"] == {"checkout"}
    assert {n: m.metrics.job for n, m in p.monitors.items()} == {"checkout": "checkout", "storefront": "storefront"}
    assert p.ctx.policy.policy == Policy.load(os.path.join(ROOT, "policy.yaml"))


@pytest.mark.parametrize("change, message", [
    ({"resaoner": "rules"}, "resaoner"),
    ({"services": []}, "services"),
    ({"services": [{"name": "a", "url": "u"}]}, "exactly one of"),
    ({"services": [{"name": "../a", "url": "u", "path": "."}]}, "name"),
    ({"services": [{"name": "a", "url": "u", "path": "."}] * 2}, "unique"),
    ({"services": [{"name": "a", "url": "u", "path": "/nonexistent"}]}, "not a directory"),
    ({"policy": "other.yaml"}, "other.yaml"),  # never falls back to default guardrails
])
def test_refuses_a_bad_config(tmp_path, repo, change, message):
    with pytest.raises(ConfigError, match=message):
        build_platform(ServeConfig.load(write(tmp_path, repo, **change)))


def test_model_written_code_needs_an_isolated_sandbox(tmp_path, repo, monkeypatch):
    monkeypatch.setenv("ANTHROPIC_API_KEY", "test")
    for reasoner in ("claude", "auto"):  # auto picks Claude when there is a key
        with pytest.raises(ConfigError, match="isolated sandbox"):
            build_platform(ServeConfig.load(write(tmp_path, repo, reasoner=reasoner)))
    for ok in ({"sandbox": "docker"}, {"allow_model_code_in_local_sandbox": True}):
        build_platform(ServeConfig.load(write(tmp_path, repo, reasoner="claude", **ok)))


def test_warns_when_the_control_plane_is_exposed(tmp_path, repo, caplog):
    build_platform(ServeConfig.load(write(tmp_path, repo, control_host="0.0.0.0")))
    assert "anyone who can reach it can approve" in caplog.text


def get(port, path):
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{port}{path}", timeout=2) as r:
            return r.status, json.loads(r.read())
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read())


def test_process_serves_and_stops_cleanly_on_sigterm(tmp_path, repo):
    port = free_port()
    proc = subprocess.Popen([sys.executable, "-m", "remediator.serve", "--config",
                             write(tmp_path, repo, control_port=port)], cwd=ROOT, stderr=subprocess.PIPE, text=True)
    try:
        deadline = time.time() + 20
        while True:
            try:
                assert get(port, "/healthz") == (200, {"status": "ok", "problem": None})
                break
            except OSError:
                assert proc.poll() is None and time.time() < deadline
                time.sleep(0.1)
        proc.send_signal(signal.SIGTERM)
        _, err = proc.communicate(timeout=15)
    finally:
        proc.kill()
    assert proc.returncode == 0
    assert "stopped" in err.splitlines()[-1]  # logged after the platform has shut down


def test_process_reports_a_bad_config_without_a_traceback(tmp_path, repo):
    proc = subprocess.run([sys.executable, "-m", "remediator.serve", "--config", write(tmp_path, repo, nope=1)],
                          cwd=ROOT, capture_output=True, text=True, timeout=30)
    assert proc.returncode == 1
    assert "guardrail cannot start" in proc.stderr and "Traceback" not in proc.stderr


def test_healthz_fails_once_the_bus_has_lost_redis(repo, service):
    if not shutil.which("redis-server"):
        pytest.skip("redis-server not installed")
    port = free_port()
    redis = subprocess.Popen(["redis-server", "--port", str(port), "--save", "", "--appendonly", "no"],
                             stdout=subprocess.DEVNULL)

    async def run():
        import redis.asyncio as client
        conn = client.Redis(port=port)
        for _ in range(100):
            try:
                await conn.ping()
                break
            except client.ConnectionError:
                await asyncio.sleep(0.05)
        await conn.aclose()
        bus = RedisStreamsBus(f"redis://127.0.0.1:{port}/0", block_ms=100)
        p = build(TestClientServiceClient(service), repo, policy=Policy(), reasoner=RuleReasoner(), bus=bus)
        http = TestClient(create_app(p), base_url="http://localhost:8100")
        seen = [(await asyncio.to_thread(http.get, "/healthz")).json()["problem"]]
        await p.start(poll=False)
        await asyncio.sleep(0.3)
        seen.append((await asyncio.to_thread(http.get, "/healthz")).status_code)
        redis.kill()
        for _ in range(100):
            if bus.failure():
                break
            await asyncio.sleep(0.05)
        response = await asyncio.to_thread(http.get, "/healthz")
        seen += [response.status_code, response.json()["problem"]]
        await p.stop()
        return seen

    try:
        before, running, lost, problem = asyncio.run(run())
    finally:
        redis.kill()
        redis.wait()
    assert before == "not running" and running == 200
    assert lost == 503 and "a bus consumer stopped" in problem
