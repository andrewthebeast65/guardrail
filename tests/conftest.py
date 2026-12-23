import os
import shutil
import subprocess
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SERVICE_SRC = os.path.join(ROOT, "demo_service")
if SERVICE_SRC not in sys.path:
    sys.path.insert(0, SERVICE_SRC)


@pytest.fixture
def repo(tmp_path):
    """A fresh git copy of the demo service: the repository the platform patches."""
    dst = tmp_path / "repo"
    shutil.copytree(SERVICE_SRC, dst, ignore=shutil.ignore_patterns("__pycache__", ".pytest_cache"))
    for args in (["init", "-q", "-b", "main"], ["add", "-A"],
                 ["-c", "user.name=t", "-c", "user.email=t@example.com", "commit", "-q", "-m", "init"]):
        subprocess.run(["git", "-C", str(dst), *args], check=True)
    return str(dst)


@pytest.fixture
def service():
    """The demo service in-process, with clean state."""
    from fastapi.testclient import TestClient

    from app import state
    from app.main import app
    from app.telemetry import TELEMETRY
    from app.tracing import TRACES

    state.DEPLOY.update(version="1.4.0", previous_version=None, bad_release=False)
    state.FAULTS.update(inventory_latency_ms=0)
    TELEMETRY.reset()
    TRACES.clear()
    return TestClient(app)
