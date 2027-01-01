"""Request tracing with OpenTelemetry.

Every service request is a server span; calls to dependencies are client spans under it. Finished
traces go to an in-process store that /internal/traces serves, which stands in for a tracing
backend (Tempo, Jaeger). To export to a real one as well, add its span processor to `PROVIDER`.

Trace context crosses services in the W3C `traceparent` header: `trace_headers` puts it on an outgoing
call, `request_span` picks it up. Each service stores only its own half of the trace. The `parent_id` of
a request is the `id` of the client span in the caller that made it, which joins the two halves.
"""
import collections
import contextlib
import json
import os
import sys
import threading
from collections.abc import Mapping

from opentelemetry import trace
from opentelemetry.context import Context
from opentelemetry.sdk.trace import ReadableSpan, Span, SpanProcessor, TracerProvider
from opentelemetry.sdk.trace.sampling import ALWAYS_ON
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator

SERVICE_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
MAX_BODY_BYTES = 4096  # larger request bodies are left out of the trace
REQUEST_BODY = "app.request.body"
REQUEST_SPAN = "app.request.span_id"  # on every span: the request in this process that it belongs to


class TraceStore(SpanProcessor):
    """Keeps the most recent finished requests. Bounded in requests, spans per request and open requests.

    Spans are grouped by request, not by trace id: a caller can make several calls within one trace,
    also at the same time, and the trace id comes from whoever called us.
    """

    def __init__(self, max_traces: int = 200, max_spans: int = 500, max_open: int = 256):
        self.max_spans = max_spans
        self.max_open = max_open
        self._open: collections.OrderedDict[str, list[ReadableSpan]] = collections.OrderedDict()
        self._done: collections.deque = collections.deque(maxlen=max_traces)
        self._lock = threading.Lock()

    def on_start(self, span: Span, parent_context: Context | None = None) -> None:
        if _is_request(span):
            request = _hex(span.context.span_id)
            with self._lock:
                self._open[request] = []
                while len(self._open) > self.max_open:  # requests that never ended
                    self._open.popitem(last=False)
        else:
            parent = trace.get_current_span(parent_context)
            request = (getattr(parent, "attributes", None) or {}).get(REQUEST_SPAN)
        if request:
            span.set_attribute(REQUEST_SPAN, request)

    def on_end(self, span: ReadableSpan) -> None:
        request = span.attributes.get(REQUEST_SPAN)
        with self._lock:
            if _is_request(span):  # ends last, which completes the request
                self._done.append((span, self._open.pop(request, [])))
            elif (children := self._open.get(request)) is not None and len(children) < self.max_spans:
                children.append(span)

    def slowest(self, since: float = 0.0, path: str | None = None, limit: int = 20,
                trace_ids: list[str] | None = None) -> list[dict]:
        """Requests that ended at or after `since` (Unix time), slowest first. Optionally only those on
        one route, or only those that belong to the given traces."""
        with self._lock:
            done = list(self._done)
        hits = [(root, children) for root, children in done
                if root.end_time / 1e9 >= since and (path is None or root.attributes.get("http.route") == path)
                and (trace_ids is None or _trace_id(root) in trace_ids)]
        hits.sort(key=lambda t: t[0].end_time - t[0].start_time, reverse=True)
        return [_render(root, children) for root, children in hits[:max(0, limit)]]

    def clear(self) -> None:
        with self._lock:
            self._open.clear()
            self._done.clear()


def _is_request(span: ReadableSpan) -> bool:
    """Whether this is the server span of a request: no parent, or one in the service that called us."""
    return span.parent is None or span.parent.is_remote


def _hex(span_id: int) -> str:
    return f"{span_id:016x}"


def _trace_id(span: ReadableSpan) -> str:
    return f"{span.context.trace_id:032x}"


def _render(root: ReadableSpan, children: list[ReadableSpan]) -> dict:
    a = root.attributes
    body = a.get(REQUEST_BODY)
    request = None
    if body is not None:
        query = a.get("url.query")
        request = {"method": a["http.request.method"], "path": a["url.path"] + (f"?{query}" if query else ""),
                   "json": json.loads(body)}
    return {
        "trace_id": _trace_id(root), "span_id": _hex(root.context.span_id),
        "parent_id": _hex(root.parent.span_id) if root.parent else None,  # the caller's client span
        "method": a.get("http.request.method"), "path": a.get("http.route"),
        "status": a.get("http.response.status_code"), "ts": root.end_time / 1e9,
        "duration_ms": _ms(root.end_time - root.start_time), "request": request,
        "spans": [{"id": _hex(s.context.span_id),
                   # None: directly under the request
                   "parent": None if s.parent.span_id == root.context.span_id else _hex(s.parent.span_id),
                   "name": s.name, "start_ms": _ms(s.start_time - root.start_time),
                   "duration_ms": _ms(s.end_time - s.start_time),
                   "error": s.status.status_code is trace.StatusCode.ERROR,
                   "attributes": {k: v for k, v in s.attributes.items() if k != REQUEST_SPAN}}
                  for s in sorted(children, key=lambda s: s.start_time)],
    }


def _ms(ns: int) -> float:
    return round(ns / 1e6, 3)


TRACES = TraceStore()
# Its own provider rather than the global one, so importing the app never reconfigures the process.
PROVIDER = TracerProvider(sampler=ALWAYS_ON)
PROVIDER.add_span_processor(TRACES)
_tracer = PROVIDER.get_tracer(__name__)
_propagator = TraceContextTextMapPropagator()


@contextlib.contextmanager
def request_span(method: str, url_path: str, query: str, body, headers: Mapping[str, str]):
    """Server span for one request, in the caller's trace if it sent a valid `traceparent` and in a new
    one if not. The route and status are set by `finish_request`."""
    parent = _propagator.extract(headers, context=Context())
    attributes = {"http.request.method": method, "url.path": url_path}
    if query:
        attributes["url.query"] = query
    encoded = json.dumps(body)
    if len(encoded) <= MAX_BODY_BYTES:
        attributes[REQUEST_BODY] = encoded
    with _tracer.start_as_current_span(method, context=parent, kind=trace.SpanKind.SERVER,
                                       attributes=attributes) as span:
        yield span


def span_ids(span: trace.Span) -> dict[str, str]:
    """What identifies a request in the trace feed, for a record that is kept somewhere else."""
    return {"trace_id": _trace_id(span), "span_id": _hex(span.context.span_id)}


def trace_headers() -> dict[str, str]:
    """Headers that make the service we call continue this trace. Use inside the call's `client_span`."""
    headers: dict[str, str] = {}
    _propagator.inject(headers)
    return headers


def finish_request(span: trace.Span, method: str, route: str, status: int) -> None:
    span.update_name(f"{method} {route}")
    span.set_attributes({"http.route": route, "http.response.status_code": status})
    if status >= 500:
        span.set_status(trace.StatusCode.ERROR)


@contextlib.contextmanager
def client_span(name: str, **attributes):
    """Client span for one dependency call, tagged with the client function that made it (`code.*`)
    and the application line that called that function (`app.caller.*`)."""
    client = sys._getframe(2)  # 0 is this generator, 1 is contextlib's __enter__
    attributes = {**attributes, "code.function.name": client.f_code.co_name,
                  "code.file.path": _relative(client.f_code.co_filename)}
    caller = client.f_back
    if caller is not None and _in_service(caller.f_code.co_filename):
        attributes.update({"app.caller.file": _relative(caller.f_code.co_filename),
                           "app.caller.line": caller.f_lineno,
                           "app.caller.function": caller.f_code.co_name})
    with _tracer.start_as_current_span(name, kind=trace.SpanKind.CLIENT, attributes=attributes) as span:
        yield span


def _in_service(filename: str) -> bool:
    return os.path.abspath(filename).startswith(SERVICE_ROOT + os.sep)


def _relative(filename: str) -> str:
    return os.path.relpath(os.path.abspath(filename), SERVICE_ROOT)
