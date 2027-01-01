"""Checkout microservice monitored by the remediation platform."""
import time

from fastapi import FastAPI, Query, Request
from fastapi.responses import JSONResponse, PlainTextResponse
from pydantic import BaseModel

from . import inventory, pricing, state
from .errors import InvalidInput
from .telemetry import TELEMETRY
from .tracing import TRACES, finish_request, request_span, span_ids

app = FastAPI(title="checkout-service")
UNMETERED = ("/internal", "/metrics")  # control and scrape traffic is not service traffic

# Export the routes the platform alerts on at zero from the start, so the first burst of
# errors after a scrape is visible to PromQL increase() (see Telemetry.declare).
TELEMETRY.declare("POST", "/checkout", ("200", "422", "500"))
TELEMETRY.declare("GET", "/health", ("200", "503"))


@app.middleware("http")
async def telemetry_middleware(request: Request, call_next):
    if request.url.path.startswith(UNMETERED):
        return await call_next(request)
    start = time.perf_counter()
    body = None
    if request.method in ("POST", "PUT", "PATCH"):
        try:
            body = await request.json()
        except Exception:
            body = None
    with request_span(request.method, request.url.path, request.url.query, body, request.headers) as span:
        try:
            response = await call_next(request)
            status = response.status_code
        except Exception as exc:  # unhandled error -> 500 + captured trace
            TELEMETRY.record_error(exc, request.method, request.url.path, body, span_ids(span))
            response = JSONResponse({"error": "internal_error"}, status_code=500)
            status = 500
        route = request.scope.get("route")
        path = getattr(route, "path", None) or "<unmatched>"  # route template: bounded label set
        finish_request(span, request.method, path, status)
    TELEMETRY.record(path, status, (time.perf_counter() - start) * 1000, request.method)
    return response


@app.exception_handler(InvalidInput)
async def invalid_input_handler(_: Request, exc: InvalidInput):
    return JSONResponse({"error": "invalid_input", "detail": str(exc)}, status_code=422)


class Item(BaseModel):
    sku: str
    price_cents: int
    qty: int


class CheckoutRequest(BaseModel):
    items: list[Item]
    coupon: str | None = None


@app.post("/checkout")
def checkout(req: CheckoutRequest):
    if state.DEPLOY["bad_release"]:
        raise RuntimeError("config error: PAYMENT_GATEWAY_URL is not set")
    items = [i.model_dump() for i in req.items]
    reserved = inventory.reserve(items)
    return {"reserved": reserved, **pricing.total(items, req.coupon)}


@app.get("/health")
def health():
    if state.DEPLOY["bad_release"]:
        return JSONResponse({"status": "degraded", "version": state.DEPLOY["version"]}, status_code=503)
    return {"status": "ok", "version": state.DEPLOY["version"]}


@app.get("/metrics", response_class=PlainTextResponse)
def prometheus_metrics():
    """Prometheus scrape endpoint (text exposition format 0.0.4)."""
    body = TELEMETRY.prometheus_text(version=state.DEPLOY["version"],
                                     previous_version=state.DEPLOY["previous_version"],
                                     deployed_at=state.DEPLOY["deployed_at"],
                                     healthy=not state.DEPLOY["bad_release"])
    return PlainTextResponse(body, media_type="text/plain; version=0.0.4; charset=utf-8")


# ---- internal endpoints (metrics for the monitor, demo deploy controls) ----

@app.get("/internal/metrics")
def metrics():
    return {**TELEMETRY.snapshot(), "version": state.DEPLOY["version"],
            "previous_version": state.DEPLOY["previous_version"],
            "deployed_at": state.DEPLOY["deployed_at"],
            "healthy": not state.DEPLOY["bad_release"]}


@app.get("/internal/errors")
def errors(since: float = 0.0):
    return TELEMETRY.recent_errors(since)


@app.get("/internal/traces")
def traces(since: float = 0.0, path: str | None = None, limit: int = 20,
           trace_id: list[str] | None = Query(None)):
    """Recent request traces, slowest first. Repeat `trace_id` to look up several."""
    return TRACES.slowest(since, path, limit, trace_id)


class DeployRequest(BaseModel):
    version: str
    bad: bool = False


@app.post("/internal/deploy")
def deploy(req: DeployRequest):
    state.DEPLOY.update(previous_version=state.DEPLOY["version"], version=req.version,
                        deployed_at=time.time(), bad_release=req.bad)
    if not req.bad:
        state.KNOWN_GOOD.add(req.version)
    TELEMETRY.reset()  # metrics and traces are scoped to the running release
    TRACES.clear()
    return state.DEPLOY


class RollbackRequest(BaseModel):
    to_version: str


@app.post("/internal/rollback")
def rollback(req: RollbackRequest):
    if req.to_version not in state.KNOWN_GOOD:
        return JSONResponse({"error": f"unknown or unhealthy version {req.to_version}"}, status_code=409)
    state.DEPLOY.update(previous_version=state.DEPLOY["version"], version=req.to_version,
                        deployed_at=time.time(), bad_release=False)
    TELEMETRY.reset()
    TRACES.clear()
    return state.DEPLOY


class FaultRequest(BaseModel):
    inventory_latency_ms: int = 0


@app.post("/internal/faults")
def faults(req: FaultRequest):
    state.FAULTS.update(req.model_dump())
    return state.FAULTS
