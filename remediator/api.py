"""Control plane: a JSON API and a web UI to inspect incidents and record human approval decisions.

There is no login. Anyone who can reach the port can decide, so keep it on localhost or behind a
proxy that authenticates. What is enforced here is that a *web page* cannot borrow the reach of an
approver's browser: see `_refusal`.
"""
from __future__ import annotations

from importlib import resources
from typing import Annotated
from urllib.parse import urlsplit

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse, Response
from pydantic import BaseModel, StringConstraints

from .approvals import ApprovalError
from .orchestrator import Platform

LOCAL_HOSTS = {"localhost", "127.0.0.1", "::1"}
UI_FILES = {"/": ("index.html", "text/html"), "/ui/app.js": ("app.js", "text/javascript"),
            "/ui/style.css": ("style.css", "text/css")}
UI_CSP = ("default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; img-src data:; "
          "base-uri 'none'; form-action 'none'; frame-ancestors 'none'")


class DecisionIn(BaseModel):
    approved: bool
    # Ends up in the commit message as `Approved-by:`, so it must be a single, non-empty line.
    approver: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=100,
                                               pattern=r"^[^\x00-\x1f\x7f\u0085\u2028\u2029]+$")]
    reason: Annotated[str, StringConstraints(strip_whitespace=True, max_length=2000)] = ""


def _host(netloc: str) -> str | None:
    try:
        return urlsplit(f"//{netloc}").hostname
    except ValueError:
        return None


def _refusal(request: Request, hosts: set[str]) -> tuple[int, str] | None:
    """Why this request may come from a hostile page in an approver's browser, or None."""
    # DNS rebinding: evil.example re-resolved to 127.0.0.1 is same-origin to the browser, but the
    # Host header still names evil.example.
    host = request.headers.get("host", "")
    if _host(host) not in hosts:
        return 421, "unknown Host; start the control plane with its public address (--control-url)"
    if request.method in ("GET", "HEAD", "OPTIONS"):
        return None
    # Cross-site request forgery: browsers send Origin with every cross-origin POST, and cannot send
    # a JSON content type across origins without a preflight, which is never granted here.
    origin = request.headers.get("origin")
    if origin is not None and _host(urlsplit(origin).netloc) not in hosts:
        return 403, "cross-origin request refused"
    if request.headers.get("sec-fetch-site", "same-origin") not in ("same-origin", "none"):
        return 403, "cross-origin request refused"
    if request.headers.get("content-type", "").split(";")[0].strip().lower() != "application/json":
        return 415, "send application/json"
    return None


def create_app(platform: Platform, control_url: str | None = None) -> FastAPI:
    """`control_url` is the address approvers use. Its host is accepted next to localhost; requests
    for any other host are refused."""
    app = FastAPI(title="remediator control plane")
    ctx = platform.ctx
    hosts = LOCAL_HOSTS | ({h} if control_url and (h := urlsplit(control_url).hostname) else set())
    ui = {path: (resources.files(__package__).joinpath("ui", name).read_bytes(), media)
          for path, (name, media) in UI_FILES.items()}

    @app.middleware("http")
    async def guard(request: Request, call_next):
        refused = _refusal(request, hosts)
        response = (JSONResponse({"detail": refused[1]}, status_code=refused[0]) if refused
                    else await call_next(request))
        response.headers["x-content-type-options"] = "nosniff"
        response.headers["x-frame-options"] = "DENY"  # no clickjacking of the approve button
        response.headers["referrer-policy"] = "no-referrer"
        response.headers["cache-control"] = "no-store"  # incidents hold source code and captured requests
        return response

    def serve_ui(path: str):
        body, media = ui[path]

        async def handler():
            return Response(body, media_type=media, headers={"content-security-policy": UI_CSP})
        return handler

    for path in ui:
        app.get(path, include_in_schema=False)(serve_ui(path))

    # The app may be served from another thread than the platform's. Everything that touches platform
    # state runs on the platform's own event loop, through `platform.call`.

    @app.get("/healthz")
    async def healthz():
        """For a liveness probe: 503 when only a restart helps, e.g. after the bus lost Redis."""
        async def read():
            return platform.problem()
        problem = await platform.call(read)
        return JSONResponse({"status": "failing" if problem else "ok", "problem": problem},
                            status_code=503 if problem else 200)

    @app.get("/incidents")
    async def incidents():
        async def read():
            waiting = {a.incident_id: a for a in ctx.approvals.pending()}
            out = []
            for i in ctx.incidents.all():
                apr = waiting.get(i.id)
                out.append(i.model_dump(include={"id", "service", "kind", "severity", "state", "opened_at"}) | {
                    "summary": (i.context.get("diagnosis") or {}).get("summary"),
                    "caused_by": (i.context.get("correlation") or {}).get("caused_by"),
                    "pending_approval": apr and {"id": apr.id, "action": apr.action, "expires_at": apr.expires_at}})
            return out
        return await platform.call(read)

    @app.get("/incidents/{incident_id}")
    async def incident(incident_id: str):
        async def read():
            return ctx.incidents.get(incident_id).model_dump() | {
                "approvals": [a.model_dump() for a in ctx.approvals.for_incident(incident_id)]}
        try:
            return await platform.call(read)
        except KeyError:
            raise HTTPException(404, f"no incident {incident_id}")

    @app.get("/dependencies")
    async def dependencies():
        """Per service: the calls seen in its traces, compared with its `depends_on`."""
        async def read():
            return [ctx.calls.report(t.service.name, ctx.dependencies.get(t.service.name, frozenset()), ctx.monitors)
                    for t in ctx.targets()]
        return await platform.call(read)

    @app.get("/approvals")
    async def approvals():
        async def read():
            return [a.model_dump() for a in ctx.approvals.pending()]
        return await platform.call(read)

    @app.post("/approvals/{approval_id}/decision")
    async def decide(approval_id: str, d: DecisionIn):
        async def write():
            return (await ctx.approvals.decide(approval_id, d.approved, d.approver, d.reason)).model_dump()
        try:
            return await platform.call(write)
        except ApprovalError as exc:
            raise HTTPException(409, str(exc))

    @app.get("/audit")
    def audit(limit: int = 200):
        return ctx.bus.audit.entries[-limit:]

    return app
