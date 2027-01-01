"""Storefront: turns a cart into an order by calling the checkout service.

The second service of the demo. It has no planted bug. When it fails, it is because checkout does,
which is what the platform has to work out.
"""
import time

from fastapi import FastAPI, Query, Request
from fastapi.responses import JSONResponse, PlainTextResponse
from pydantic import BaseModel, Field

from . import catalog, checkout_client, state
from .errors import DependencyError, InvalidInput
from .telemetry import TELEMETRY
from .tracing import TRACES, finish_request, request_span, span_ids

app = FastAPI(title="storefront-service")
UNMETERED = ("/internal", "/metrics")  # control and scrape traffic is not service traffic

TELEMETRY.declare("POST", "/orders", ("200", "422", "500", "502"))
TELEMETRY.declare("GET", "/health", ("200",))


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
        except Exception as exc:  # captured with its trace, then 502 or 500
            TELEMETRY.record_error(exc, request.method, request.url.path, body, span_ids(span))
            status, error = (502, "bad_gateway") if isinstance(exc, DependencyError) else (500, "internal_error")
            response = JSONResponse({"error": error}, status_code=status)
        route = request.scope.get("route")
        path = getattr(route, "path", None) or "<unmatched>"  # route template: bounded label set
        finish_request(span, request.method, path, status)
    TELEMETRY.record(path, status, (time.perf_counter() - start) * 1000, request.method)
    return response


@app.exception_handler(InvalidInput)
async def invalid_input_handler(_: Request, exc: InvalidInput):
    return JSONResponse({"error": "invalid_input", "detail": str(exc)}, status_code=422)


class Line(BaseModel):
    sku: str
    qty: int = Field(ge=1)


class Order(BaseModel):
    lines: list[Line] = Field(min_length=1)
    coupon: str | None = None


@app.post("/orders")
def order(req: Order):
    items = [{"sku": line.sku, "qty": line.qty, "price_cents": catalog.price(line.sku)} for line in req.lines]
    return {"status": "placed", "total_cents": checkout_client.checkout(items, req.coupon)["total_cents"]}


@app.get("/health")
def health():
    """Our own health only. A failing checkout must not get the storefront restarted or rolled back."""
    return {"status": "ok", "version": state.DEPLOY["version"]}


@app.get("/metrics", response_class=PlainTextResponse)
def prometheus_metrics():
    return PlainTextResponse(TELEMETRY.prometheus_text(**state.DEPLOY, healthy=True),
                             media_type="text/plain; version=0.0.4; charset=utf-8")


@app.get("/internal/metrics")
def metrics():
    return {**TELEMETRY.snapshot(), **state.DEPLOY, "healthy": True}


@app.get("/internal/errors")
def errors(since: float = 0.0):
    return TELEMETRY.recent_errors(since)


@app.get("/internal/traces")
def traces(since: float = 0.0, path: str | None = None, limit: int = 20,
           trace_id: list[str] | None = Query(None)):
    """Recent request traces, slowest first. Repeat `trace_id` to look up several."""
    return TRACES.slowest(since, path, limit, trace_id)
