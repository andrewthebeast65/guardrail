"""End-to-end demo: run the storefront and checkout services, break checkout three ways, watch the platform respond.

    python -m remediator.demo --auto-approve        # unattended
    python -m remediator.demo                       # approve via the control-plane API
"""
from __future__ import annotations

import argparse
import asyncio
import atexit
import json
import logging
import os
import random
import shutil
import subprocess
import sys
import threading
import time
import urllib.error

import uvicorn

from .agents.monitor import Thresholds
from .metrics import PrometheusMetricsSource
from .notify import channels_from_env
from .orchestrator import Platform, Service, build
from .policy import CanaryPolicy, Policy
from .reasoner import make_reasoner
from .service_client import HttpServiceClient

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SERVICE_SRC = os.path.join(ROOT, "demo_service")
STOREFRONT_SRC = os.path.join(ROOT, "storefront_service")


def say(msg: str) -> None:
    print(f"\033[1m[demo]\033[0m {msg}", flush=True)


def prepare_repo(workdir: str, name: str = "checkout", src: str = SERVICE_SRC) -> str:
    """A git working copy of the service source: the 'repository' the platform patches."""
    repo = os.path.join(workdir, f"{name}-repo")
    shutil.rmtree(repo, ignore_errors=True)
    shutil.copytree(src, repo, ignore=shutil.ignore_patterns("__pycache__", ".pytest_cache"))
    for args in (["init", "-q", "-b", "main"], ["add", "-A"],
                 ["-c", "user.name=demo", "-c", "user.email=demo@example.com", "commit", "-q", "-m", "initial"]):
        subprocess.run(["git", "-C", repo, *args], check=True)
    return repo


def serve(app, port: int) -> uvicorn.Server:
    server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port, log_level="warning"))
    threading.Thread(target=server.run, daemon=True).start()
    while not server.started:
        time.sleep(0.05)
    return server


def start_storefront(repo: str, port: int, checkout_url: str) -> HttpServiceClient:
    """The storefront runs in a process of its own: its package is called `app`, like checkout's."""
    proc = subprocess.Popen([sys.executable, "-m", "uvicorn", "app.main:app", "--host", "127.0.0.1",
                             "--port", str(port), "--log-level", "critical"], cwd=repo,
                            env={**os.environ, "CHECKOUT_URL": checkout_url, "PYTHONDONTWRITEBYTECODE": "1"})
    atexit.register(proc.terminate)
    svc = HttpServiceClient(f"http://127.0.0.1:{port}", name="storefront")
    deadline = time.time() + 20
    while True:
        if proc.poll() is not None or time.time() > deadline:
            raise RuntimeError(f"the storefront did not start on port {port}")
        try:
            svc.get("/health")
            return svc
        except OSError:
            time.sleep(0.1)


def orders(storefront: HttpServiceClient, n: int) -> None:
    """Traffic through the storefront, which calls checkout once per order."""
    for _ in range(n):
        try:
            storefront.post("/orders", {"lines": [{"sku": "mug", "qty": 1}]})
        except urllib.error.HTTPError:
            pass


def traffic(svc: HttpServiceClient, n: int, bad_coupon_ratio: float = 0.0, items: int = 1) -> None:
    for _ in range(n):
        coupon = "WINTER25" if random.random() < bad_coupon_ratio else random.choice([None, "SAVE10"])
        body = {"items": [{"sku": f"sku-{k}", "price_cents": 1999, "qty": 1} for k in range(items)],
                "coupon": coupon}
        try:
            svc.post("/checkout", body)
        except urllib.error.HTTPError:
            pass


async def wait_for(platform: Platform, pred, timeout: float = 60.0):
    end = time.time() + timeout
    while time.time() < end:
        for inc in platform.ctx.incidents.all():
            if pred(inc):
                return inc
        await asyncio.sleep(0.2)
    raise TimeoutError("demo step timed out")


async def approve_when_requested(platform: Platform, incident_id: str, auto: bool, cp_port: int,
                                 timeout: float = 60.0) -> None:
    end = time.time() + timeout
    while True:
        pending = [a for a in platform.ctx.approvals.pending() if a.incident_id == incident_id]
        if pending:
            break
        if time.time() > end:
            inc = platform.ctx.incidents.get(incident_id)
            raise TimeoutError(f"{incident_id} never asked for approval "
                               f"(state={inc.state})")
        await asyncio.sleep(0.2)
    apr = pending[0]
    say(f"approval requested: {apr.id} [{apr.action}] {apr.summary}")
    if apr.action == "open_pr":
        print(apr.details["diff"])
    if auto:
        say("--auto-approve: approving as 'demo-auto-approver' (never do this outside a demo)")
        await platform.ctx.approvals.decide(apr.id, True, "demo-auto-approver", "demo", approver_is_bot=True)
    else:
        say("waiting for a human. Decide at http://localhost:%d/#/incidents/%s or with:\n"
            "  curl -X POST localhost:%d/approvals/%s/decision "
            "-H 'content-type: application/json' -d '{\"approved\": true, \"approver\": \"<you>\"}'"
            % (cp_port, incident_id, cp_port, apr.id))


async def main(args) -> None:
    logging.basicConfig(level=logging.WARNING)
    workdir = os.path.abspath(args.workdir)
    os.makedirs(workdir, exist_ok=True)
    repo = prepare_repo(workdir)

    sys.path.insert(0, SERVICE_SRC)
    from app.main import app as service_app  # the "deployed" service

    started = time.time()
    serve(service_app, args.port)
    svc = HttpServiceClient(f"http://127.0.0.1:{args.port}")
    storefront_repo = prepare_repo(workdir, "storefront", STOREFRONT_SRC)
    storefront = await asyncio.to_thread(start_storefront, storefront_repo, args.storefront_port, svc.base_url)
    policy = Policy.load(os.path.join(ROOT, "policy.yaml"))
    if args.auto_approve:
        policy.allow_bot_approvers = True
    # Shorter than policy.yaml, to keep the demo short.
    policy.canary = CanaryPolicy(window_s=5, interval_s=1, min_requests=10, max_failed_checks=3, timeout_s=90)
    metrics = (PrometheusMetricsSource(args.prometheus, job=args.prometheus_job, window_s=30)
               if args.prometheus else None)
    storefront_metrics = (PrometheusMetricsSource(args.prometheus, job="storefront", window_s=30)
                          if args.prometheus else None)
    if metrics:
        # Prometheus must see the fresh process (counters at zero) before any traffic, or the
        # first burst has no baseline and the last scrape still says the target is down.
        say(f"waiting for Prometheus at {args.prometheus} to scrape job={args.prometheus_job!r}")
        await asyncio.to_thread(metrics.wait_until_scraped, started, 60.0)
        await asyncio.to_thread(storefront_metrics.wait_until_scraped, started, 60.0)
    channels = channels_from_env()
    control_url = args.control_url or f"http://localhost:{args.control_port}"
    platform = build(svc, repo, policy=policy, reasoner=make_reasoner(args.reasoner),
                     # fresh Redis namespace per run so state from an earlier demo is not resumed
                     redis_url=args.redis, redis_prefix=f"remediator-demo-{int(time.time())}",
                     audit_path=os.path.join(workdir, "audit.jsonl"),
                     sandbox_runner=args.sandbox, poll_interval_s=1.0,
                     thresholds=Thresholds(min_requests=10, error_rate=0.05, p95_ms=400, cooldown_s=20),
                     metrics=metrics, notify=channels,
                     control_url=control_url,
                     peers=[Service(storefront, storefront_repo, depends_on=["checkout"], metrics=storefront_metrics)])

    async def release_scraped() -> None:
        """With Prometheus, wait for its first scrape of a new release before sending traffic:
        the monitor scopes queries to the running release, whose series need a zero sample."""
        if metrics:
            await asyncio.to_thread(metrics.wait_until_scraped, time.time(), 30.0)

    from .api import create_app
    serve(create_app(platform, control_url), args.control_port)
    await platform.start()
    say(f"checkout :{args.port}, storefront :{args.storefront_port}, control plane {control_url}, reasoner={platform.ctx.reasoner.name}, "
        f"bus={type(platform.ctx.bus).__name__}, sandbox={args.sandbox}, metrics={platform.monitor.metrics.name}, "
        f"notify={','.join(c.name for c in channels) or 'off'}")

    # 1. latent code bug -> reproduce, fix, verify, PR
    say("scenario 1: marketing launched coupon WINTER25, which the service does not know")
    await asyncio.to_thread(traffic, svc, 40, 0.3)
    inc = await wait_for(platform, lambda i: i.kind == "error_spike")
    await approve_when_requested(platform, inc.id, args.auto_approve, args.control_port)
    inc = await wait_for(platform, lambda i: i.id == inc.id and i.state in ("pr_opened", "escalated"),
                         timeout=args.approval_timeout)
    say(f"{inc.id} -> {inc.state}: {json.dumps(inc.timeline[-1], default=str)}")

    # 2. bad deploy -> rollback; the storefront fails with it, and must not be treated as broken itself
    say("scenario 2: checkout 1.5.0 ships with a missing config value, and the storefront's orders fail too")
    await asyncio.to_thread(svc.post, "/internal/deploy", {"version": "1.5.0", "bad": True})
    await release_scraped()
    await asyncio.to_thread(orders, storefront, 15)
    inc2 = await wait_for(platform, lambda i: i.kind == "deploy_regression")
    front = await wait_for(platform, lambda i: i.service == "storefront" and i.state in ("linked", "escalated"))
    say(f"storefront {front.id} -> {front.state}: {json.dumps(front.timeline[-1], default=str)}")
    followed = [r["request"] for r in (front.context.get("correlation") or {}).get("requests", []) if r["request"]]
    await approve_when_requested(platform, inc2.id, args.auto_approve, args.control_port)
    inc2 = await wait_for(platform, lambda i: i.id == inc2.id and i.state in ("canary", "escalated"),
                          timeout=args.approval_timeout)
    if inc2.state == "canary":
        say(f"{inc2.id}: rolled back to 1.4.0, watching it under live traffic before calling it mitigated")
        await release_scraped()  # the rollback restarted 1.4.0's counters
        while inc2.state == "canary":  # ends by itself: the canary times out
            await asyncio.to_thread(orders, storefront, 3)
            await asyncio.sleep(0.5)
    say(f"{inc2.id} -> {inc2.state}: {(inc2.context.get('canary') or {}).get('reason', '')}")

    # 3. slow dependency behind an N+1 -> find it in the traces, batch the calls, PR
    say("scenario 3: inventory database slows down, and checkout calls it once per item")
    await asyncio.to_thread(svc.post, "/internal/faults", {"inventory_latency_ms": 120})
    await asyncio.to_thread(traffic, svc, 12, 0.0, 4)
    inc3 = await wait_for(platform, lambda i: i.kind == "latency_spike")
    await approve_when_requested(platform, inc3.id, args.auto_approve, args.control_port)
    inc3 = await wait_for(platform, lambda i: i.id == inc3.id and i.state in ("pr_opened", "escalated"),
                          timeout=args.approval_timeout)
    say(f"{inc3.id} -> {inc3.state}: {inc3.context['diagnosis']['summary']}")
    await asyncio.to_thread(svc.post, "/internal/faults", {"inventory_latency_ms": 0})

    # The storefront's incident closes when its own traffic is clean, not when checkout's closes.
    if front.state == "linked":
        say(f"{front.id}: waiting for the storefront to show clean traffic of its own")
        deadline = time.time() + policy.correlation.recovery_s + 30
        while front.state == "linked" and time.time() < deadline:
            await asyncio.to_thread(orders, storefront, 3)
            await asyncio.sleep(0.5)
    say(f"{front.id} -> {front.state}: {front.timeline[-1].get('reason', '')}")

    await platform.stop()
    say("incidents:")
    for i in platform.ctx.incidents.all():
        print(f"  {i.id} {i.severity} {i.service:10} {i.kind:18} {i.state}")
    say(f"audit log: {os.path.join(workdir, 'audit.jsonl')}")
    say(f"PR branches: {subprocess.run(['git', '-C', repo, 'branch', '--list', 'remediation/*'], capture_output=True, text=True).stdout.strip()}")
    # Unattended runs (CI) must fail when a scenario ends in an escalation instead of a fix.
    if args.auto_approve:
        wrong = [f"{i.id} ended {i.state}, expected {want}" for i, want in
                 ((inc, "pr_opened"), (inc2, "mitigated"), (inc3, "pr_opened"), (front, "resolved")) if i.state != want]
        if len(found := platform.ctx.incidents.all()) != 4:
            wrong.append(f"{len(found)} incidents, expected 4")
        if not any(r["status"] == 500 and (r.get("error") or {}).get("type") == "RuntimeError" for r in followed):
            wrong.append(f"the failed orders were not traced to checkout's error: {followed}")
        if wrong:
            sys.exit("demo failed: " + "; ".join(wrong))


def cli() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--auto-approve", action="store_true", help="approve gated actions automatically (demo only)")
    p.add_argument("--reasoner", choices=["auto", "rules", "claude"], default="auto")
    p.add_argument("--sandbox", choices=["local", "docker"], default="local")
    p.add_argument("--redis", default=None, help="redis URL; omit for the in-memory bus")
    p.add_argument("--prometheus", default=None, metavar="URL",
                   help="read service health from this Prometheus server (e.g. http://localhost:9090) "
                        "instead of the service's /internal/metrics")
    p.add_argument("--prometheus-job", default="checkout", help="scrape job name of the checkout service")
    p.add_argument("--workdir", default=".demo")
    p.add_argument("--port", type=int, default=8099)
    p.add_argument("--storefront-port", type=int, default=8098)
    p.add_argument("--control-port", type=int, default=8100)
    p.add_argument("--control-url", default=None, metavar="URL",
                   help="address of the control plane as your approvers reach it, for links in "
                        "notifications (default http://localhost:<control-port>)")
    p.add_argument("--approval-timeout", type=float, default=600)
    asyncio.run(main(p.parse_args()))


if __name__ == "__main__":
    cli()
