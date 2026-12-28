"""Control plane: the JSON API, the web UI's files, and protection against hostile web pages."""
import asyncio
import re
import shutil
import subprocess
import threading
import time

import httpx
import pytest
import uvicorn
from fastapi.testclient import TestClient

from remediator.agents.monitor import Thresholds
from remediator.api import UI_FILES, create_app
from remediator.incidents import Incident
from remediator.orchestrator import build
from remediator.policy import Policy
from remediator.reasoner import RuleReasoner
from remediator.service_client import TestClientServiceClient

DIFF = "--- a/app/pricing.py\n+++ b/app/pricing.py\n@@ -1 +1 @@\n-x\n+y\n"


@pytest.fixture
def platform(repo, service):
    return build(TestClientServiceClient(service), repo, policy=Policy(), reasoner=RuleReasoner())


def client(platform, base_url="http://localhost:8100", **kw):
    return TestClient(create_app(platform, **kw), base_url=base_url)


def park(platform, action="open_pr"):
    """An incident waiting for a decision."""
    inc = platform.ctx.incidents.add(Incident(service="checkout", kind="error_spike", signature="s",
                                              state="awaiting_approval",
                                              context={"diagnosis": {"summary": "unknown coupon"}}))
    return inc, asyncio.run(platform.ctx.approvals.request(inc.id, action, "fix it", {"diff": DIFF}, source="gate"))


def decision(**kw):
    return {"approved": True, "approver": "alice", **kw}


# ---- what the UI reads ----

def test_list_shows_the_diagnosis_and_what_waits_for_a_decision(platform):
    quiet = platform.ctx.incidents.add(Incident(service="checkout", kind="latency_spike", signature="q"))
    inc, req = park(platform)
    rows = {r["id"]: r for r in client(platform).get("/incidents").json()}
    assert rows[quiet.id]["summary"] is None and rows[quiet.id]["pending_approval"] is None
    assert rows[inc.id]["summary"] == "unknown coupon"
    assert rows[inc.id]["pending_approval"] == {"id": req.id, "action": "open_pr", "expires_at": req.expires_at}


def test_detail_includes_every_approval_with_its_diff_and_outcome(platform):
    inc, req = park(platform)
    c = client(platform)
    [apr] = c.get(f"/incidents/{inc.id}").json()["approvals"]
    assert apr["status"] == "pending" and apr["details"]["diff"] == DIFF

    r = c.post(f"/approvals/{req.id}/decision", json=decision(approved=False, reason="too risky"))
    assert r.status_code == 200
    [apr] = c.get(f"/incidents/{inc.id}").json()["approvals"]
    assert (apr["status"], apr["decided_by"], apr["reason"]) == ("denied", "alice", "too risky")
    assert c.get("/approvals").json() == []
    assert c.get("/incidents/inc-nope").status_code == 404


def test_a_second_click_does_not_change_a_decision(platform):
    _, req = park(platform)
    c = client(platform)
    assert c.post(f"/approvals/{req.id}/decision", json=decision(approved=False)).status_code == 200
    late = c.post(f"/approvals/{req.id}/decision", json=decision(approver="bob"))
    assert late.status_code == 409 and "is denied" in late.json()["detail"]
    assert platform.ctx.approvals.get(req.id).decided_by == "alice"


@pytest.mark.parametrize("approver", ["", "   ", "x" * 101, "alice\nApproved-by: bob", "a\u2028b"])
def test_approver_must_be_one_printable_line(platform, approver):
    # It is written into the commit message, where a line break could forge another trailer.
    _, req = park(platform)
    r = client(platform).post(f"/approvals/{req.id}/decision", json=decision(approver=approver))
    assert r.status_code == 422
    assert platform.ctx.approvals.get(req.id).status == "pending"


# ---- hostile pages in the approver's browser ----

@pytest.mark.parametrize("headers, status", [
    ({"origin": "https://evil.example"}, 403),
    ({"origin": "null"}, 403),
    ({"origin": "http://localhost:3000", "sec-fetch-site": "same-site"}, 403),
    ({"content-type": "text/plain"}, 415),  # what a cross-origin page can send without a preflight
    ({"content-type": ""}, 415),
    ({"host": "evil.example:8100"}, 421),   # DNS rebinding
    ({"host": "[bad"}, 421),
])
def test_other_sites_cannot_decide(platform, headers, status):
    _, req = park(platform)
    r = client(platform).post(f"/approvals/{req.id}/decision", content='{"approved": true, "approver": "x"}',
                              headers={"content-type": "application/json", **headers})
    assert r.status_code == status
    assert platform.ctx.approvals.get(req.id).status == "pending"


def test_other_hosts_cannot_read_incidents(platform):
    assert client(platform, "http://evil.example:8100").get("/incidents").status_code == 421
    for host in ("localhost", "127.0.0.1", "[::1]"):
        assert client(platform, f"http://{host}:8100").get("/incidents").status_code == 200


def test_decision_through_the_configured_public_address(platform):
    _, req = park(platform)
    c = client(platform, "https://guardrail.example", control_url="https://guardrail.example/")
    r = c.post(f"/approvals/{req.id}/decision", json=decision(),
               headers={"origin": "https://guardrail.example", "sec-fetch-site": "same-origin"})
    assert r.status_code == 200 and r.json()["status"] == "approved"


# ---- the UI's own files ----

def test_ui_is_served_with_a_strict_policy(platform):
    c = client(platform)
    for path, (_, media) in UI_FILES.items():
        r = c.get(path)
        assert r.status_code == 200 and r.headers["content-type"].startswith(media)
        csp = r.headers["content-security-policy"]
        assert "script-src 'self'" in csp and "unsafe" not in csp and "frame-ancestors 'none'" in csp
        assert r.headers["x-frame-options"] == "DENY"
    page = c.get("/").text
    assert set(re.findall(r'(?:src|href)="(/[^"]*)"', page)) == set(UI_FILES) - {"/"}


def test_ui_never_builds_markup_from_strings(platform):
    # Error messages, request bodies and model output are untrusted. The CSP is the second barrier.
    js = client(platform).get("/ui/app.js").text
    assert not re.search(r"innerHTML|outerHTML|insertAdjacentHTML|document\.write|\beval\(|new Function", js)


# ---- served from another thread, as in production and the demo ----

@pytest.fixture
def redis_url(tmp_path):
    if not shutil.which("redis-server"):
        pytest.skip("redis-server not installed")
    proc = subprocess.Popen(["redis-server", "--port", "6397", "--save", "", "--appendonly", "no",
                             "--dir", str(tmp_path)], stdout=subprocess.DEVNULL)
    time.sleep(0.5)
    yield "redis://127.0.0.1:6397/0"
    proc.terminate()
    proc.wait()


@pytest.mark.parametrize("bus", ["memory", "redis"])
def test_decision_from_the_serving_thread_reaches_the_agents(bus, repo, service, request):
    url = request.getfixturevalue("redis_url") if bus == "redis" else None

    async def run():
        p = build(TestClientServiceClient(service), repo, policy=Policy(), reasoner=RuleReasoner(),
                  thresholds=Thresholds(min_requests=5, cooldown_s=0), redis_url=url)
        server = uvicorn.Server(uvicorn.Config(create_app(p), host="127.0.0.1", port=0, log_level="warning"))
        thread = threading.Thread(target=server.run, daemon=True)
        thread.start()

        async def until(check):
            for _ in range(300):
                if found := check():
                    return found
                await asyncio.sleep(0.1)
            raise TimeoutError([(i.state, i.timeline[-1]) for i in p.ctx.incidents.all()])

        await until(lambda: server.started)
        port = server.servers[0].sockets[0].getsockname()[1]
        await p.start(poll=False)
        try:
            for _ in range(6):
                service.post("/checkout", json={"items": [{"sku": "a", "price_cents": 100, "qty": 1}],
                                                "coupon": "WINTER25"})
            await p.monitor.check_once()
            [req] = await until(p.ctx.approvals.pending)
            async with httpx.AsyncClient(trust_env=False) as http:
                r = await http.post(f"http://127.0.0.1:{port}/approvals/{req.id}/decision", json=decision())
            assert r.status_code == 200, r.text
            await until(lambda: p.ctx.incidents.get(req.incident_id).state == "pr_opened")
        finally:
            server.should_exit = True
            await asyncio.to_thread(thread.join, 10)
            await p.stop()

    asyncio.run(run())
