"""Decides whether an incident is another service's failure passed on. Pure functions; the agent that
acts on them is `agents/correlation.py`.

Failing at the same time proves nothing, so a link needs three things:

* the caller is configured to depend on the service (`depends_on`),
* the caller's own telemetry blames it: most of the captured errors are failed calls to it, or most of
  the request time is spent waiting for it, and
* that service has an incident of its own that is current and of a kind that explains the failure.
"""
from __future__ import annotations

from collections import Counter
from typing import Any

from .incidents import CLOSED, TERMINAL, Incident, IncidentStore
from .tracing import MIN_SHARE

ERROR_KINDS = {"error_spike", "deploy_regression"}
FINISHED = TERMINAL - {"linked"}  # a linked incident is still being worked on, one service further down


def blame(kind: str, errors: list[dict[str, Any]], spans: dict[str, Any] | None) -> dict[str, Any] | None:
    """The service that this anomaly's evidence points to: {dependency, failure, share}, or None.

    A `deploy_regression` never blames another service. The release that just went out is the better
    suspect, and it can also be what makes the dependency fail.
    """
    if kind == "error_spike" and errors:
        failures = Counter((d["service"], d["failure"]) for e in errors if (d := e.get("dependency")))
        by_service: Counter[str] = Counter()
        for (service, _), n in failures.items():
            by_service[service] += n
        if by_service:
            service, n = by_service.most_common(1)[0]
            if n > len(errors) / 2:
                failure = max((f for f in failures if f[0] == service), key=failures.__getitem__)[1]
                return {"dependency": service, "failure": failure, "share": round(n / len(errors), 3)}
    if kind == "latency_spike" and spans and not spans.get("n_plus_one"):  # an N+1 is the caller's own bug
        shares: Counter[str] = Counter()
        for op in spans.get("operations") or []:
            if op.get("service"):
                shares[op["service"]] += op["share"]
        if shares:
            service, share = shares.most_common(1)[0]
            if share >= MIN_SHARE:
                return {"dependency": service, "failure": "slow", "share": round(share, 3)}
    return None


def first_request(blamed: dict[str, Any] | None) -> str | None:
    """In words, the request in the blamed service behind the failure, if one was found or looked for."""
    requests = (blamed or {}).get("requests") or []
    best = next((r for r in requests if r["request"]), requests[0] if requests else None)
    return best["summary"] if best else None


def explains(root: Incident, blamed: dict[str, Any], now: float, active_s: float) -> bool:
    """Whether `root` accounts for a failure blamed on its service: open, still happening, right kind."""
    if root.service != blamed["dependency"] or root.state in CLOSED:
        return False
    if blamed["failure"] == "http_5xx" and root.kind not in ERROR_KINDS:
        return False  # being slow does not make it answer 500
    # A finished one (say, with its pull request open) only counts while its anomaly keeps firing.
    return root.state not in TERMINAL or now - root.context.get("last_seen_at", root.opened_at) <= active_s


def find_root(store: IncidentStore, inc: Incident, blamed: dict[str, Any], now: float,
              active_s: float, final: bool) -> Incident | None:
    """The newest incident that explains `inc`, never one that is itself waiting on `inc`.

    One that the platform is done with (pull request open, or escalated) only counts when the answer
    is `final`. Before that it is ambiguous: the dependency may have just broken in a second way, with
    that incident about to open, and the old one would take the blame.
    """
    found = [i for i in store.all() if explains(i, blamed, now, active_s) and not _caused_by(store, i, inc.id)
             and (final or i.state not in FINISHED)]
    return max(found, key=lambda i: i.opened_at, default=None)


def _caused_by(store: IncidentStore, inc: Incident, incident_id: str) -> bool:
    """Whether following the links from `inc` leads to `incident_id` (services can call each other)."""
    seen: set[str] = set()
    while inc.id not in seen:
        if inc.id == incident_id:
            return True
        seen.add(inc.id)
        parent = (inc.context.get("correlation") or {}).get("caused_by")
        if inc.state != "linked" or not parent:
            return False
        inc = store.get(parent)
    return False
