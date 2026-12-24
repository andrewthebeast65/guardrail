"""Exception signature rules: the patches they write, the cases they decline, and the pipeline to a PR."""
import asyncio
import json
import subprocess
import sys
import textwrap
import traceback

import pytest

from remediator import patching
from remediator.agents.monitor import Thresholds
from remediator.orchestrator import build
from remediator.policy import Policy
from remediator.reasoner import RuleReasoner
from remediator.signatures import propose

HEAD = "from .errors import InvalidInput\n\n"


class InvalidInput(ValueError):
    pass


def load(source):
    ns = {"InvalidInput": InvalidInput}
    exec(compile(source.replace(HEAD.strip(), ""), "app/x.py", "exec"), ns)
    return ns["f"]


def crash(source, arg, body=None):
    """Call f(arg), which must crash, and describe it the way the service's telemetry does."""
    with pytest.raises(Exception) as info:
        load(source)(arg)
    lines = source.splitlines()
    frames = [{"file": "app/x.py", "line": fr.lineno, "func": fr.name, "code": lines[fr.lineno - 1].strip()}
              for fr in traceback.extract_tb(info.value.__traceback__) if fr.filename == "app/x.py"]
    return {"type": info.type.__name__, "message": str(info.value), "frames": frames,
            "request": {"method": "POST", "path": "/x", "json": arg if body is None else body}}


def fix(source, error, **more_sources):
    patch = propose(error, {"app/x.py": source, **more_sources})
    if patch is None:
        return None
    [edit] = patch.edits
    assert source.count(edit.search) == 1
    return source.replace(edit.search, edit.replace)


def func(body, sig="p", head=HEAD):
    return f"{head}def f({sig}):\n" + textwrap.indent(textwrap.dedent(body), "    ")


ITEMS = [{"sku": "a", "n": 2}, {"n": 1}]  # the second item has no sku


@pytest.mark.parametrize("source, arg, good, line", [
    (func("""\
        out = []
        for item in p:
            out.append(item["sku"].upper())
        return out
        """), ITEMS, [{"sku": "a"}], "if 'sku' not in item:"),
    (func("""\
        for item in p["items"]:
            label = (item["n"],
                     item["sku"])
        return label
        """), {"items": ITEMS}, {"items": ITEMS[:1]}, "if 'sku' not in item:"),
    (func('return p["note"].strip()\n'), {"note": None}, {"note": " x "}, "if p['note'] is None:"),
    (func('return p.get("note").strip()\n'), {"note": None}, {"note": " x "}, "if p.get('note') is None:"),
    (func('return p["total"] // p["ways"]\n'), {"total": 9, "ways": 0}, {"total": 9, "ways": 2},
     "if p['ways'] == 0:"),
    (func('t = p["total"]\nt /= p["ways"]\nreturn t\n'), {"total": 9, "ways": 0}, {"total": 9, "ways": 2},
     "if p['ways'] == 0:"),
], ids=["key-in-loop", "key-multi-line", "none", "none-get", "zero", "zero-augmented"])
def test_rejects_the_bad_request_and_nothing_else(source, arg, good, line):
    fixed = fix(source, crash(source, arg))
    assert line in fixed
    with pytest.raises(InvalidInput):
        load(fixed)(arg)
    assert load(fixed)(good) == load(source)(good)


def test_get_when_the_next_line_already_handles_none():
    source = func('row = p["row"]  # optional\nif row is None:\n    return "none"\nreturn row\n', head="")
    fixed = fix(source, crash(source, {}))
    assert "row = p.get('row')  # optional\n" in fixed
    assert load(fixed)({}) == "none" and load(fixed)({"row": 1}) == 1


def test_get_beats_rejecting_for_a_lookup_table():
    source = func("pct = TABLE[p]\nif not pct:\n    return 0\nreturn pct\n", head=HEAD + "TABLE = {'a': 1}\n\n")
    fixed = fix(source, crash(source, "b"))
    assert "pct = TABLE.get(p)" in fixed and load(fixed)("b") == 0


def test_repeated_line_gets_enough_context_to_match_once():
    source = func("""\
        if p["mode"] == "a":
            x = p["total"] / p["ways"]
        else:
            x = p["total"] / p["ways"]
        return x
        """)
    arg = {"mode": "b", "total": 4, "ways": 0}
    fixed = fix(source, crash(source, arg))
    assert fixed.count("raise InvalidInput") == 1
    with pytest.raises(InvalidInput):
        load(fixed)(arg)


MODEL = "class Req(BaseModel):\n    note: str | None = None\n"


def test_an_omitted_field_must_be_declared_by_the_request_model():
    source = func('return p["note"].strip()\n')
    error = crash(source, {"note": None}, body={"id": 1})
    assert fix(source, error) is None  # nothing says `note` comes from the client
    assert "if p['note'] is None:" in fix(source, error, **{"app/main.py": MODEL})


NOTE, WAYS = {"note": None, "flag": 0}, {"total": 1, "ways": 0}


@pytest.mark.parametrize("source, arg, body", [
    (func('return p["note"].strip()\n'), NOTE, {"note": "fine"}),               # the client sent a good value
    (func('return p["ways"] and 1 % p["ways"] or 1 // p["ways"]\n'), WAYS, None),  # not always evaluated
    (func('return 1 / p["ways"] + 1 / p["total"]\n'), WAYS, None),              # two candidates
    (func('return 1 / (p["ways"] * 2)\n'), WAYS, None),                         # not a plain field
    (func('return 1 / len(p["note"])\n'), {"note": []}, None),
    (func('note = p["note"]\nreturn note.strip()\n'), NOTE, None),              # a local, not an input
    (func('p = dict(p)\nreturn p["note"].strip()\n'), NOTE, None),              # reassigned
    (func('return [i["sku"] for i in p]\n'), ITEMS, None),                      # inside a comprehension
    (func('try:\n    return p["note"].strip()\nexcept ValueError:\n    return 1\n'), NOTE, None),
    (func('if p["note"].strip():\n    return 1\n'), NOTE, None),                # not a simple statement
    (func('x = 1; return p["note"].strip()\n'), NOTE, None),
    (func('return p["note"].strip()\n', head=""), NOTE, None),                  # no InvalidInput to raise
    (func("return note.strip()\n", sig="note: str | None"), None, {"note": None}),  # None is allowed
    (func('raise RuntimeError("other")\n'), NOTE, None),
])
def test_declines(source, arg, body):
    assert fix(source, crash(source, arg, body)) is None


def test_declines_when_the_source_differs_from_the_running_release():
    source = func('return p["note"].strip()\n')
    error = crash(source, NOTE)
    assert fix("\n" + source, error) is None
    assert fix("def f(:\n", error) is None
    assert propose(error, {}) is None


# -- pipeline ---------------------------------------------------------------------------------

CAPTURE = """
import json, sys
from fastapi.testclient import TestClient
from app.main import app
client = TestClient(app)
for _ in range(6):
    client.post("/checkout", json=json.loads(sys.argv[1]))
print(json.dumps({p: client.get(p).json() for p in ("/internal/metrics", "/internal/errors")}))
"""


class Recorded:
    """A service that answers with telemetry recorded from the patched copy of the demo service."""
    name = "checkout"

    def __init__(self, repo, body):
        out = subprocess.run([sys.executable, "-c", CAPTURE, json.dumps(body)], cwd=repo, check=True,
                             env={"PYTHONPATH": repo}, capture_output=True, text=True).stdout
        self.answers = json.loads(out)

    def get(self, path):
        return self.answers[path.split("?")[0]]


def introduce_bug(repo, field, code):
    """Add an optional request field to the service, and code in pricing.py that mishandles it."""
    for path, old, new in [
        ("app/main.py", "    coupon: str | None = None\n", f"    coupon: str | None = None\n    {field}\n"),
        ("app/main.py", "pricing.total(items, req.coupon)", "pricing.extras(req), **pricing.total(items, req.coupon)"),
    ]:
        text = open(f"{repo}/{path}").read()
        assert text.count(old) == 1
        open(f"{repo}/{path}", "w").write(text.replace(old, new))
    with open(f"{repo}/app/pricing.py", "a") as f:
        f.write(f"\n\ndef extras(req) -> dict:\n    {code}\n")
    subprocess.run(["git", "-C", repo, "-c", "user.name=t", "-c", "user.email=t@example.com",
                    "commit", "-qam", "extras"], check=True)


@pytest.mark.parametrize("field, code, extra, guard", [
    ("gift_note: str | None = ''", 'return {"note": req.gift_note.strip()}', {"gift_note": None},
     "+    if req.gift_note is None:"),
    ("split_ways: int = 1", 'return {"each": 1000 // req.split_ways}', {"split_ways": 0},
     "+    if req.split_ways == 0:"),
    ("ship_to: dict = {'zip': ''}", 'return {"zip": req.ship_to["zip"]}', {"ship_to": {"city": "x"}}, None),
], ids=["none", "zero", "undeclared-key"])
def test_exception_to_pr(repo, field, code, extra, guard):
    introduce_bug(repo, field, code)
    body = {"items": [{"sku": "a", "price_cents": 100, "qty": 1}], **extra}

    async def run():
        p = build(Recorded(repo, body), repo, policy=Policy(), reasoner=RuleReasoner(),
                  thresholds=Thresholds(min_requests=5, cooldown_s=0))
        await p.start(poll=False)
        assert await p.monitor.check_once() == ["error_spike"]
        await p.ctx.bus.drain()
        for apr in p.ctx.approvals.pending():
            await p.ctx.approvals.decide(apr.id, True, "alice")
        await p.ctx.bus.drain()
        await p.stop()
        return p

    [inc] = asyncio.run(run()).ctx.incidents.all()
    if guard is None:  # reproduced, but nothing shows that the client owes the service a `zip`
        assert inc.state == "escalated" and "produced no fix" in str(inc.timeline[-1])
        return
    assert inc.state == "pr_opened", inc.timeline
    assert guard in inc.context["diff"]
    assert patching.lines_changed(repo, patching.Patch.model_validate(inc.context["patch"])) == 2
