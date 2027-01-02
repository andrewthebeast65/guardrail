"""The Helm chart: what it renders is a config the platform accepts, and keeps the guardrails closed.
deploy/kind/smoke.py installs it on a real cluster."""
import os
import shutil
import subprocess

import pytest
import yaml

from remediator.policy import Policy
from remediator.serve import ServeConfig

from .conftest import ROOT

CHART = os.path.join(ROOT, "deploy", "helm", "guardrail")

if not shutil.which("helm"):
    if os.environ.get("REMEDIATOR_REQUIRE_HELM"):
        pytest.fail("helm is required but not installed", pytrace=False)
    pytest.skip("helm not installed", allow_module_level=True)


def helm(tmp_path, values):
    path = tmp_path / "values.yaml"
    path.write_text(yaml.safe_dump(values))
    return subprocess.run(["helm", "template", "guardrail", CHART, "--kube-version", "1.34.0", "-f", str(path)],
                          capture_output=True, text=True, timeout=60)


def render(tmp_path, **values):
    proc = helm(tmp_path, values)
    assert proc.returncode == 0, proc.stderr
    return {(d["kind"], d["metadata"]["name"]): d for d in yaml.safe_load_all(proc.stdout) if d}


def load(tmp_path, docs):
    """The platform's view of the rendered ConfigMap."""
    for name, text in docs["ConfigMap", "guardrail"]["data"].items():
        (tmp_path / name).write_text(text)
    config = ServeConfig.load(str(tmp_path / "config.yaml"))
    return config, Policy.load(config.policy)


DEMO = {"demo": {"enabled": True}}
PAYMENTS = {"name": "payments", "url": "http://payments:8080", "git": {"url": "https://example.com/p.git"}}


def test_demo_config_and_default_guardrails(tmp_path):
    docs = render(tmp_path, **DEMO)
    config, policy = load(tmp_path, docs)
    assert policy == Policy.load(os.path.join(ROOT, "policy.yaml"))
    assert config.control_host == "127.0.0.1" and config.reasoner == "rules"
    for s in config.services:
        host = s.url.removeprefix("http://").removesuffix(":8080")
        assert ("Service", host) in docs and ("Deployment", host) in docs
        assert os.path.isdir(os.path.join(ROOT, s.git.subdir, "app"))
    assert {s.name: s.depends_on for s in config.services} == {"checkout": [], "storefront": ["checkout"]}


def test_policy_values_change_only_what_they_name(tmp_path):
    docs = render(tmp_path, **DEMO, policy={"canary": {"window_s": 60}, "allowed_actions": ["open_pr"]})
    _, policy = load(tmp_path, docs)
    expected = Policy.load(os.path.join(ROOT, "policy.yaml"))
    expected.canary.window_s, expected.allowed_actions = 60, ["open_pr"]
    assert policy == expected


def test_control_plane_and_redis_are_not_reachable(tmp_path):
    docs = render(tmp_path, config={"services": [PAYMENTS]})
    assert set(docs) == {("ConfigMap", "guardrail"), ("StatefulSet", "guardrail"), ("NetworkPolicy", "guardrail")}
    assert docs["NetworkPolicy", "guardrail"]["spec"]["ingress"] == []
    [redis] = docs["StatefulSet", "guardrail"]["spec"]["template"]["spec"]["initContainers"]
    assert redis["command"][1:3] == ["--bind", "127.0.0.1"]


def test_auth_proxy_is_the_only_way_in(tmp_path):
    proxy = {"name": "proxy", "image": "proxy:1", "ports": [{"containerPort": 9000}]}
    docs = render(tmp_path, config={"services": [PAYMENTS], "control_url": "https://guardrail.example"},
                  authProxy={"container": proxy, "port": 9000})
    assert [p["targetPort"] for p in docs["Service", "guardrail"]["spec"]["ports"]] == [9000]
    assert docs["NetworkPolicy", "guardrail"]["spec"]["ingress"] == [{"ports": [{"port": 9000}]}]
    assert proxy in docs["StatefulSet", "guardrail"]["spec"]["template"]["spec"]["containers"]


def test_single_writer_and_locked_down_containers(tmp_path):
    docs = render(tmp_path, **DEMO)
    assert docs["StatefulSet", "guardrail"]["spec"]["replicas"] == 1
    for (kind, name), doc in docs.items():
        if kind not in ("StatefulSet", "Deployment"):
            continue
        pod = doc["spec"]["template"]["spec"]
        assert pod["automountServiceAccountToken"] is False and pod["securityContext"]["runAsNonRoot"] is True, name
        for c in pod["containers"] + pod.get("initContainers", []):
            assert c["securityContext"] == {"allowPrivilegeEscalation": False, "readOnlyRootFilesystem": True,
                                            "capabilities": {"drop": ["ALL"]}}, c["name"]


def test_external_redis_and_secrets(tmp_path):
    docs = render(tmp_path, config={"services": [PAYMENTS]}, redis={"sidecar": False}, existingSecret="guardrail-env",
                  persistence={"enabled": False})
    spec = docs["StatefulSet", "guardrail"]["spec"]
    [container] = spec["template"]["spec"]["containers"]
    assert "initContainers" not in spec["template"]["spec"] and "volumeClaimTemplates" not in spec
    assert container["envFrom"] == [{"secretRef": {"name": "guardrail-env"}}]
    assert "REMEDIATOR_REDIS_URL" not in [e["name"] for e in container["env"]]  # comes from the secret


@pytest.mark.parametrize("values, message", [
    ({}, "nothing to monitor"),
    ({**DEMO, "config": {"control_host": "0.0.0.0"}}, "config.control_host is set by the chart"),
])
def test_refuses_values_that_cannot_work(tmp_path, values, message):
    proc = helm(tmp_path, values)
    assert proc.returncode != 0 and message in proc.stderr
