"""Run the platform as a long-lived process against services that are already running.

    python -m remediator.serve --config guardrail.yaml

The config file names the services, where their source is, and the guardrails (see `ServeConfig`).
Secrets come from the environment: REMEDIATOR_REDIS_URL, ANTHROPIC_API_KEY, GITHUB_TOKEN and the
notification variables in `notify.py`. There is no automatic approval in this mode.
"""
from __future__ import annotations

import argparse
import asyncio
import contextlib
import ipaddress
import logging
import os
import signal
import sys
from typing import Annotated, Literal

import uvicorn
import yaml
from pydantic import BaseModel, ConfigDict, Field, StringConstraints, ValidationError, model_validator

from .agents.monitor import Thresholds
from .api import create_app
from .checkout import CheckoutError, GitSource, sync
from .metrics import PrometheusMetricsSource
from .notify import channels_from_env
from .orchestrator import Platform, Service, build
from .policy import Policy
from .reasoner import RuleReasoner, make_reasoner
from .sandbox import SandboxUnavailable
from .service_client import HttpServiceClient

log = logging.getLogger(__name__)

REDIS_URL_ENV = "REMEDIATOR_REDIS_URL"


class ConfigError(ValueError):
    """The platform must not start with this configuration."""


class ServiceConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")
    # Also a directory name below `workdir`.
    name: Annotated[str, StringConstraints(pattern=r"^[a-z0-9]([a-z0-9-]*[a-z0-9])?$", max_length=63)]
    url: str
    path: str | None = None          # a git working copy that somebody else maintains, or
    git: GitSource | None = None     # a repository for the platform to clone
    depends_on: list[str] = []
    github_repo: str | None = None   # "owner/name"; with GITHUB_TOKEN, fixes become draft pull requests
    prometheus_job: str | None = None  # default: the service's name

    @model_validator(mode="after")
    def _one_source(self) -> "ServiceConfig":
        if (self.path is None) == (self.git is None):
            raise ValueError("set exactly one of `path` and `git`")
        return self


class ServeConfig(BaseModel):
    """Unknown keys are errors: a misspelled setting must not silently fall back to its default."""
    model_config = ConfigDict(extra="forbid")
    services: list[ServiceConfig] = Field(min_length=1)
    policy: str = "policy.yaml"      # relative to the config file
    workdir: str = ".guardrail"      # clones and the audit log
    control_host: str = "127.0.0.1"  # the control plane has no login; see api.py before changing this
    control_port: int = 8100
    control_url: str | None = None   # its address as approvers reach it
    redis_prefix: str = "remediator"
    reasoner: Literal["auto", "rules", "claude"] = "auto"
    sandbox: Literal["local", "docker"] = "local"
    allow_model_code_in_local_sandbox: bool = False
    poll_interval_s: float = Field(default=2.0, gt=0)
    thresholds: Thresholds = Thresholds()
    prometheus_url: str | None = None  # default: each service's own /internal/metrics
    prometheus_window_s: float = Field(default=60.0, gt=0)

    @classmethod
    def load(cls, path: str) -> "ServeConfig":
        try:
            with open(path) as f:
                config = cls.model_validate(yaml.safe_load(f) or {})
        except (OSError, yaml.YAMLError, ValidationError) as exc:
            raise ConfigError(f"{path}: {exc}") from exc
        config.policy = os.path.join(os.path.dirname(os.path.abspath(path)), config.policy)
        return config


def _is_loopback(host: str) -> bool:
    try:
        return host == "localhost" or ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def build_platform(config: ServeConfig) -> Platform:
    """Fetch the services' source and assemble the platform. Blocking."""
    try:
        policy = Policy.load(config.policy)  # no fallback: never run on guardrails nobody chose
    except (OSError, yaml.YAMLError, ValidationError) as exc:
        raise ConfigError(f"policy {config.policy}: {exc}") from exc
    reasoner = make_reasoner(config.reasoner)
    if (config.sandbox == "local" and not isinstance(reasoner, RuleReasoner)
            and not config.allow_model_code_in_local_sandbox):
        # The local sandbox shares this machine and its loopback interface. Code written by a model, which
        # has read untrusted requests, could approve its own pull request there.
        raise ConfigError(
            "the Claude reasoner needs an isolated sandbox, because tests written by a model would run next to the "
            "control plane. Set `sandbox: docker`, or `reasoner: rules`, or accept the risk with "
            "`allow_model_code_in_local_sandbox: true`")
    if not _is_loopback(config.control_host):
        log.warning("the control plane has no login and listens on %s: anyone who can reach it can approve",
                    config.control_host)
    redis_url = os.environ.get(REDIS_URL_ENV) or None
    if not redis_url:
        log.warning("%s is not set: incidents and approvals are lost on restart", REDIS_URL_ENV)

    def service(s: ServiceConfig) -> Service:
        if s.git:
            try:
                root = sync(s.git, os.path.join(os.path.abspath(config.workdir), "repos", s.name))
            except CheckoutError as exc:
                raise ConfigError(f"source of {s.name}: {exc}") from exc
        else:
            root = os.path.abspath(s.path)
            if not os.path.isdir(root):
                raise ConfigError(f"source of {s.name}: {root} is not a directory")
        metrics = (PrometheusMetricsSource(config.prometheus_url, job=s.prometheus_job or s.name,
                                           window_s=config.prometheus_window_s)
                   if config.prometheus_url else None)
        return Service(HttpServiceClient(s.url, name=s.name), root, s.depends_on, metrics, s.github_repo)

    names = [s.name for s in config.services]
    if len(set(names)) != len(names):
        raise ConfigError(f"service names must be unique, got {names}")
    first, *peers = [service(s) for s in config.services]
    return build(first.client, first.repo_root, policy=policy, reasoner=reasoner, sandbox_runner=config.sandbox,
                 redis_url=redis_url, redis_prefix=config.redis_prefix,
                 audit_path=os.path.join(config.workdir, "audit.jsonl"), thresholds=config.thresholds,
                 poll_interval_s=config.poll_interval_s, github_repo=first.github_repo, metrics=first.metrics,
                 notify=channels_from_env(),
                 control_url=config.control_url or f"http://localhost:{config.control_port}",
                 depends_on=first.depends_on, peers=peers)


class _Server(uvicorn.Server):
    """uvicorn re-raises SIGTERM once it has shut down, which would end the process before the
    platform has saved its baselines. `run` handles the signals instead."""

    @contextlib.contextmanager
    def capture_signals(self):
        yield


async def run(config: ServeConfig, stop: asyncio.Event | None = None) -> None:
    """Serve until `stop` is set, or SIGTERM or SIGINT arrives."""
    if stop is None:
        stop = asyncio.Event()
        for sig in (signal.SIGTERM, signal.SIGINT):
            asyncio.get_running_loop().add_signal_handler(sig, stop.set)
    platform = await asyncio.to_thread(build_platform, config)
    app = create_app(platform, config.control_url)
    server = _Server(uvicorn.Config(app, host=config.control_host, port=config.control_port, log_level="warning"))
    await platform.start()
    try:
        serving = asyncio.create_task(server.serve())
        stopping = asyncio.create_task(stop.wait())
        ctx = platform.ctx
        log.info("watching %s; control plane on %s:%d, reasoner=%s, bus=%s, sandbox=%s, %d incidents resumed",
                 ", ".join(t.service.name for t in ctx.targets()), config.control_host, config.control_port,
                 ctx.reasoner.name, type(ctx.bus).__name__, config.sandbox, len(platform.resumed))
        await asyncio.wait({serving, stopping}, return_when=asyncio.FIRST_COMPLETED)
        stopping.cancel()
        server.should_exit = True
        await serving
    finally:
        await platform.stop()
    log.info("stopped")


def cli() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--config", required=True, metavar="FILE")
    args = p.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    try:
        asyncio.run(run(ServeConfig.load(args.config)))
    except (ConfigError, SandboxUnavailable) as exc:
        sys.exit(f"guardrail cannot start: {exc}")


if __name__ == "__main__":
    cli()
