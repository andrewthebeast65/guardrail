"""Install the Helm chart on a kind cluster and take one incident through it.

    kind create cluster --name guardrail
    docker build -t guardrail:0.1.0 . && docker build -f Dockerfile.demo -t guardrail-demo:0.1.0 .
    python deploy/kind/smoke.py

Checks that an incident reaches an approval request, that nothing else in the cluster can reach the
control plane or Redis, that the request survives the loss of the pod, that approving it commits the
fix, and that the platform recovers when Redis restarts under it. Needs Linux (pods fetch the source
from a git daemon on this machine), docker, git, helm, kind and kubectl.
"""
from __future__ import annotations

import argparse
import contextlib
import json
import os
import subprocess
import sys
import tempfile
import time
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
IMAGES = ["guardrail:0.1.0", "guardrail-demo:0.1.0"]
NS, POD, GIT_PORT, LOCAL_PORT = "guardrail", "guardrail-0", 9418, 18100
CONTROL = f"http://localhost:{LOCAL_PORT}"

# Run in the storefront's pod, which plays any other workload in the cluster.
BAD_ORDERS = """
import json, urllib.error, urllib.request
body = {"items": [{"sku": "mug", "price_cents": 1999, "qty": 1}], "coupon": "WINTER25"}
codes = []
for _ in range(20):
    try:
        codes.append(urllib.request.urlopen(urllib.request.Request("http://guardrail-checkout:8080/checkout",
            data=json.dumps(body).encode(), headers={"content-type": "application/json"})).status)
    except urllib.error.HTTPError as exc:
        codes.append(exc.code)
print(codes)
"""
CAN_CONNECT = """
import socket, sys
try:
    socket.create_connection((sys.argv[1], int(sys.argv[2])), timeout=3).close()
    print("open")
except OSError as exc:
    print("closed")
"""


def say(msg: str) -> None:
    print(f"[smoke] {msg}", flush=True)


def sh(*args: str, timeout: float = 300) -> str:
    proc = subprocess.run(args, capture_output=True, text=True, timeout=timeout)
    if proc.returncode:
        raise RuntimeError(f"{' '.join(args[:6])}: {proc.stderr.strip()[-2000:]}")
    return proc.stdout.strip()


class Cluster:
    def __init__(self, name: str):
        self.name, self.context = name, f"kind-{name}"

    def kubectl(self, *args: str) -> str:
        return sh("kubectl", "--context", self.context, "-n", NS, *args)

    def in_storefront(self, code: str, *args: str) -> str:
        return self.kubectl("exec", "deploy/guardrail-storefront", "--", "python", "-c", code, *args)

    def platform(self) -> dict:
        status = json.loads(self.kubectl("get", "pod", POD, "-o", "json"))
        containers = {c["name"]: c for c in status["status"].get("containerStatuses", [])}
        return {"uid": status["metadata"]["uid"], "ip": status["status"].get("podIP"),
                "ready": containers.get("platform", {}).get("ready", False),
                "restarts": containers.get("platform", {}).get("restartCount", 0)}

    @contextlib.contextmanager
    def control_plane(self):
        """Port-forward to the control plane, the way an approver reaches it."""
        proc = subprocess.Popen(["kubectl", "--context", self.context, "-n", NS, "port-forward", POD,
                                 f"{LOCAL_PORT}:8100"], stdout=subprocess.DEVNULL)
        try:
            wait_for("the port-forward", lambda: api("/healthz")["status"] == "ok", 30)
            yield
        finally:
            proc.terminate()
            proc.wait()


def api(path: str, body: dict | None = None):
    request = urllib.request.Request(CONTROL + path, data=json.dumps(body).encode() if body else None,
                                     headers={"content-type": "application/json"})
    with urllib.request.build_opener(urllib.request.ProxyHandler({})).open(request, timeout=10) as r:
        return json.loads(r.read())


def wait_for(what: str, check, timeout_s: float):
    """The first truthy result of `check`. Errors count as "not yet" and are shown on a timeout."""
    deadline, last = time.time() + timeout_s, None
    while time.time() < deadline:
        try:
            if result := check():
                return result
            last = None
        except (OSError, RuntimeError, LookupError) as exc:
            last = exc
        time.sleep(1)
    raise RuntimeError(f"timed out after {timeout_s:g}s waiting for {what}" + (f": {last}" if last else ""))


@contextlib.contextmanager
def git_server(network: str):
    """Serve this checkout's HEAD as branch `main` to the cluster; yields the URL."""
    configs = json.loads(sh("docker", "network", "inspect", network))[0]["IPAM"]["Config"]
    gateway = next(c["Gateway"] for c in configs if ":" not in c.get("Gateway", ":"))
    with tempfile.TemporaryDirectory() as tmp:
        bare = os.path.join(tmp, "guardrail.git")
        sh("git", "init", "-q", "--bare", bare)
        sh("git", "-C", ROOT, "push", "-q", bare, "HEAD:refs/heads/main")
        proc = subprocess.Popen(["git", "daemon", "--export-all", f"--base-path={tmp}", "--reuseaddr",
                                 f"--listen={gateway}", f"--port={GIT_PORT}"])
        try:
            yield f"git://{gateway}:{GIT_PORT}/guardrail.git"
        finally:
            proc.terminate()
            proc.wait()


def smoke(cluster: Cluster, git_url: str) -> None:
    say("installing the chart")
    sh("helm", "--kube-context", cluster.context, "upgrade", "--install", "guardrail",
       os.path.join(ROOT, "deploy", "helm", "guardrail"), "--namespace", NS, "--create-namespace",
       "--set", "demo.enabled=true", "--set", f"demo.git.url={git_url}", "--wait", "--timeout", "3m")
    first = cluster.platform()

    for port in ("8100", "6379"):
        if (got := cluster.in_storefront(CAN_CONNECT, first["ip"], port)) != "closed":
            raise RuntimeError(f"another pod can connect to port {port} of the platform: {got}")
    if (got := cluster.in_storefront(CAN_CONNECT, "guardrail-checkout", "8080")) != "open":
        raise RuntimeError("the connection test itself does not work")
    say("the control plane and Redis are out of reach for other pods")

    say(f"orders with an unknown coupon: {cluster.in_storefront(BAD_ORDERS)}")
    with cluster.control_plane():
        approval = wait_for("an approval request", lambda: api("/approvals"), 90)[0]
    say(f"{approval['incident_id']} asks for approval: {approval['summary']}")

    cluster.kubectl("delete", "pod", POD)
    wait_for("the new pod", lambda: (p := cluster.platform())["ready"] and p["uid"] != first["uid"], 120)
    with cluster.control_plane():
        if [a["id"] for a in api("/approvals")] != [approval["id"]]:
            raise RuntimeError("the approval request did not survive the loss of the pod")
        say("the request survived the loss of the pod; approving it")
        api(f"/approvals/{approval['id']}/decision", {"approved": True, "approver": "smoke-test"})
        incident = f"/incidents/{approval['incident_id']}"
        wait_for("the fix to be committed", lambda: api(incident)["state"] == "pr_opened", 60)
    branch = f"remediation/{approval['incident_id']}"
    say(cluster.kubectl("exec", POD, "-c", "platform", "--", "git", "-C", "/data/repos/checkout", "show",
                        "--stat", "--format=%s%n%n%b", branch))

    before = cluster.platform()["restarts"]
    cluster.kubectl("exec", POD, "-c", "redis", "--", "sh", "-c", "kill 1")
    wait_for("the platform to restart after it lost Redis",
             lambda: (p := cluster.platform())["restarts"] > before and p["ready"], 150)
    with cluster.control_plane():
        if api(incident)["state"] != "pr_opened":
            raise RuntimeError("the incident did not survive the Redis restart")
    say("recovered from a Redis restart with its incidents")


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--cluster", default="guardrail", help="name of the kind cluster")
    p.add_argument("--skip-load", action="store_true", help="the images are already on the cluster's nodes")
    args = p.parse_args()
    cluster = Cluster(args.cluster)
    if not args.skip_load:
        say("loading images")
        sh("kind", "load", "docker-image", "--name", args.cluster, *IMAGES)
    with git_server("kind") as url:
        try:
            smoke(cluster, url)
        except Exception as exc:
            for cmd in (["get", "pods", "-o", "wide"], ["get", "events", "--sort-by=.lastTimestamp"],
                        ["logs", POD, "-c", "platform", "--tail=80"]):
                with contextlib.suppress(Exception):
                    print(cluster.kubectl(*cmd), file=sys.stderr)
            sys.exit(f"[smoke] FAILED: {exc}")
    say("passed")


if __name__ == "__main__":
    main()
