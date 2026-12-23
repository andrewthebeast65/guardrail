"""Latency diagnosis: trace analysis, the N+1 batch rewrite, and the pipeline from spike to PR."""
import asyncio
import subprocess
import textwrap

import pytest

from remediator.agents.monitor import Thresholds
from remediator.batching import batch_edit
from remediator.events import Topics
from remediator.orchestrator import build
from remediator.policy import Policy
from remediator.reasoner import RuleReasoner
from remediator.service_client import TestClientServiceClient
from remediator.tracing import analyze, slow_route


# -- trace analysis ---------------------------------------------------------------------------

def span(i, start, ms, name="db.get", line=7, parent=None):
    attrs = {"code.file.path": "app/db.py", "code.function.name": "get"}
    if line:
        attrs |= {"app.caller.file": "app/x.py", "app.caller.line": line, "app.caller.function": "load"}
    return {"id": f"s{i}", "parent": parent, "name": name, "start_ms": start, "duration_ms": ms, "attributes": attrs}


def trace(spans, ms=100.0, path="/x", status=200, request=True):
    return {"path": path, "status": status, "duration_ms": ms, "spans": spans,
            "request": {"method": "GET", "path": path, "json": None} if request else None}


def sequential(n, ms=20.0, **kw):
    return [span(i, i * ms, ms, **kw) for i in range(n)]


def test_finds_n_plus_one():
    out = analyze([trace(sequential(4)), trace(sequential(3)), trace([], path="/other")], "/x")
    n1 = out["n_plus_one"]
    assert out["traces"] == 2
    assert (n1["file"], n1["line"], n1["function"]) == ("app/x.py", 7, "load")
    assert (n1["client_file"], n1["client_function"]) == ("app/db.py", "get")
    assert n1["calls_per_request"] == 3.5 and n1["avg_ms"] == 20 and n1["share"] == 0.7
    assert n1["example"]["calls"] == 4


@pytest.mark.parametrize("spans", [
    sequential(2, 40.0),                                         # too few calls
    sequential(4, 5.0),                                          # too small a share of the request
    [span(i, 0, 80.0) for i in range(4)],                        # parallel fan-out
    [span(i, i * 20, 20.0, line=i + 1) for i in range(4)],       # different call sites
    [span(i, i * 20, 20.0, parent=f"p{i}") for i in range(4)],   # different parents
    sequential(4, line=None),                                    # unknown call site
], ids=["few", "cheap", "parallel", "sites", "parents", "no-caller"])
def test_not_n_plus_one(spans):
    assert analyze([trace(spans)])["n_plus_one"] is None


def test_example_must_be_replayable():
    traces = [trace(sequential(4), status=500), trace(sequential(4), request=False)]
    assert analyze(traces)["n_plus_one"]["example"] is None
    assert analyze([*traces, trace(sequential(3))])["n_plus_one"]["example"]["calls"] == 3


def test_operation_share_is_self_time():
    out = analyze([trace([span("p", 0, 90, name="outer"), span(1, 5, 80, name="inner", parent="sp")])])
    assert [(o["name"], o["share"]) for o in out["operations"]] == [("inner", 0.8), ("outer", 0.1)]


def test_no_traces_no_summary():
    assert analyze([]) is None and analyze([trace([])], "/other") is None


def test_slow_route_prefers_the_regressed_one():
    metrics = {"by_path": {"/slow": {"requests": 5, "p95_ms": 900.0}, "/x": {"requests": 5, "p95_ms": 90.0}}}
    assert slow_route(metrics, None) == "/slow"
    assert slow_route(metrics, {"routes": [{"path": "/x"}]}) == "/x"
    assert slow_route({}, None) is None


# -- batch rewrite ----------------------------------------------------------------------------

CLIENT = "def get(key):\n    ...\n\ndef get_many(keys):\n    ...\n"


def loop(body, sig="items: list[dict]", header="for item in items:"):
    return f"def load({sig}):\n    out = []\n    {header}\n" + textwrap.indent(body, " " * 8) + "    return out\n"


def edit(source, client=CLIENT):
    return batch_edit("app/x.py", source, 4, client, "get")


def test_rewrite_is_equivalent_with_one_call():
    source = loop("row = db.get(item['id'])\nif row is None:\n    continue\nout.append((item['id'], row))\n")
    e = edit(source)
    assert source.count(e.search) == 1

    class Db:
        def __init__(self):
            self.calls = 0

        def get(self, k):
            self.calls += 1
            return None if k == 2 else k * 10

        def get_many(self, ks):
            self.calls += 1
            return [None if k == 2 else k * 10 for k in ks]

    results = []
    for src in (source, source.replace(e.search, e.replace)):
        db = Db()
        ns = {"db": db}
        exec(src, ns)
        results.append((ns["load"]([{"id": 1}, {"id": 2}, {"id": 3}]), db.calls))
    assert results == [([(1, 10), (3, 30)], 3), ([(1, 10), (3, 30)], 1)]


USE = "out.append(row)\n"


@pytest.mark.parametrize("source", [
    loop("row = db.get(item['id'])\nif row:\n    break\n"),
    loop("row = db.get(item['id'])\nif row:\n    return row\n"),
    loop("row = db.get(item['id'])\nif not row:\n    raise KeyError\n"),
    loop("row = db.get(item['id'] + len(out))\n" + USE),           # depends on earlier iterations
    loop("row = db.get(next_key(item))\n" + USE),                  # may have side effects
    loop("row = db.get(item['id'], timeout=1)\n" + USE),
    loop("row = db.get(item['id'])  # why\n" + USE),               # would lose the comment
    loop("row = db.get(item['id'])\n"),                            # nothing left in the loop
    loop("row = db.get(item['id'])\n" + USE, sig="items"),         # could be a generator
    loop("row = db.get(item['id'])\n" + USE, header="for item in load_all():"),
    loop("batch = 1\n" + USE),                                     # not the call
    "def load(:\n",
])
def test_rewrite_declines(source):
    assert edit(source) is None


def test_rewrite_needs_a_batch_function():
    source = loop("row = db.get(item['id'])\n" + USE)
    assert edit(source) is not None
    assert edit(source, "def get(key):\n    ...\n") is None
    assert edit(source, "def get_many(keys, tenant):\n    ...\n") is None
    assert batch_edit("app/x.py", source, 5, CLIENT, "get") is None  # another line


# -- pipeline ---------------------------------------------------------------------------------

def run_spike(repo, service, items, decide=True):
    async def run():
        p = build(TestClientServiceClient(service), repo, policy=Policy(), reasoner=RuleReasoner(),
                  thresholds=Thresholds(min_requests=5, cooldown_s=0, p95_ms=100))
        await p.start(poll=False)
        service.post("/internal/faults", json={"inventory_latency_ms": 120 // items})
        body = {"items": [{"sku": f"s{k}", "price_cents": 100, "qty": 1} for k in range(items)], "coupon": None}
        for _ in range(5):
            service.post("/checkout", json=body)
        assert await p.monitor.check_once() == ["latency_spike"]
        await p.ctx.bus.drain()
        for apr in p.ctx.approvals.pending():
            assert apr.action == "open_pr"
            await p.ctx.approvals.decide(apr.id, True, "alice")
        await p.ctx.bus.drain()
        await p.stop()
        return p

    return asyncio.run(run())


def test_n_plus_one_to_pr(repo, service):
    p = run_spike(repo, service, items=4)
    [inc] = p.ctx.incidents.all()
    assert inc.state == "pr_opened", inc.timeline
    assert "4 round trips for one request" in inc.context["repro_output"]
    dx = inc.context["diagnosis"]
    assert dx["category"] == "latency" and "N+1: reserve (app/inventory.py:" in dx["summary"]
    show = subprocess.run(["git", "-C", repo, "show", f"remediation/{inc.id}:app/inventory.py"],
                          capture_output=True, text=True, check=True).stdout
    assert "inventory_db.reserve_many([" in show and "strict=True" in show


def test_slow_dependency_without_n_plus_one_escalates_naming_it(repo, service):
    p = run_spike(repo, service, items=1)
    [inc] = p.ctx.incidents.all()
    assert inc.state == "escalated" and not p.ctx.approvals.pending()
    assert "of request time is in inventory.reserve" in inc.context["diagnosis"]["summary"]


def test_n_plus_one_without_a_safe_rewrite_escalates_with_the_finding(repo, service):
    path = f"{repo}/app/inventory_db.py"
    source = open(path).read().replace("def reserve_many", "def reserve_all")
    open(path, "w").write(source)
    p = run_spike(repo, service, items=4)
    [inc] = p.ctx.incidents.all()
    assert inc.state == "escalated"
    assert "N+1" in inc.context["diagnosis"]["summary"]
    assert "no safe automatic fix" in inc.context["diagnosis"]["root_cause"]


def test_unreadable_traces_do_not_suppress_the_anomaly(repo, service):
    class NoTraces(TestClientServiceClient):
        def get(self, path):
            if path.startswith("/internal/traces"):
                raise OSError("connection refused")
            return super().get(path)

    async def run():
        p = build(NoTraces(service), repo, policy=Policy(), reasoner=RuleReasoner(),
                  thresholds=Thresholds(min_requests=1, cooldown_s=0, p95_ms=20))
        await p.start(poll=False)
        service.post("/internal/faults", json={"inventory_latency_ms": 40})
        service.post("/checkout", json={"items": [{"sku": "a", "price_cents": 1, "qty": 1}]})
        assert await p.monitor.check_once() == ["latency_spike"]
        await p.ctx.bus.drain()
        await p.stop()
        return p

    p = asyncio.run(run())
    assert p.ctx.incidents.all()[0].state == "escalated"
    assert Topics.ESCALATED in [e["topic"] for e in p.ctx.bus.audit.entries if e["kind"] == "event"]
