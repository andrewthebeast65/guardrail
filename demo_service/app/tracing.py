"""Request tracing with OpenTelemetry.

Every service request is a server span; calls to dependencies are client spans under it. Finished
traces go to an in-process store that /internal/traces serves, which stands in for a tracing
backend (Tempo, Jaeger). To export to a real one as well, add its span processor to `PROVIDER`.
"""
import collections
import contextlib
import json
import os
import sys
import threading

from opentelemetry import trace
from opentelemetry.sdk.trace import ReadableSpan, TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor, SpanExporter, SpanExportResult
from opentelemetry.sdk.trace.sampling import ALWAYS_ON

SERVICE_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
MAX_BODY_BYTES = 4096  # larger request bodies are left out of the trace
REQUEST_BODY = "app.request.body"


class TraceStore(SpanExporter):
    """Keeps the most recent finished traces. Bounded in traces, spans per trace and open traces."""

    def __init__(self, max_traces: int = 200, max_spans: int = 500, max_open: int = 256):
        self.max_spans = max_spans
        self.max_open = max_open
        self._open: collections.OrderedDict[int, list[ReadableSpan]] = collections.OrderedDict()
        self._done: collections.deque = collections.deque(maxlen=max_traces)
        self._lock = threading.Lock()

    def export(self, spans) -> SpanExportResult:
        with self._lock:
            for span in spans:
                trace_id = span.context.trace_id
                if span.parent is None:  # the root ends last, which completes the trace
                    self._done.append((span, self._open.pop(trace_id, [])))
                    continue
                children = self._open.setdefault(trace_id, [])
                if len(children) < self.max_spans:
                    children.append(span)
                while len(self._open) > self.max_open:  # roots that never ended
                    self._open.popitem(last=False)
        return SpanExportResult.SUCCESS

    def slowest(self, since: float = 0.0, path: str | None = None, limit: int = 20) -> list[dict]:
        """Traces that ended at or after `since` (Unix time) on a route, slowest first."""
        with self._lock:
            done = list(self._done)
        hits = [(root, children) for root, children in done
                if root.end_time / 1e9 >= since and (path is None or root.attributes.get("http.route") == path)]
        hits.sort(key=lambda t: t[0].end_time - t[0].start_time, reverse=True)
        return [_render(root, children) for root, children in hits[:max(0, limit)]]

    def clear(self) -> None:
        with self._lock:
            self._open.clear()
            self._done.clear()


def _render(root: ReadableSpan, children: list[ReadableSpan]) -> dict:
    a = root.attributes
    body = a.get(REQUEST_BODY)
    request = None
    if body is not None:
        query = a.get("url.query")
        request = {"method": a["http.request.method"], "path": a["url.path"] + (f"?{query}" if query else ""),
                   "json": json.loads(body)}
    return {
        "trace_id": f"{root.context.trace_id:032x}", "path": a.get("http.route"),
        "status": a.get("http.response.status_code"), "ts": root.end_time / 1e9,
        "duration_ms": _ms(root.end_time - root.start_time), "request": request,
        "spans": [{"id": f"{s.context.span_id:016x}",
                   # None: directly under the request
                   "parent": None if s.parent.span_id == root.context.span_id else f"{s.parent.span_id:016x}",
                   "name": s.name, "start_ms": _ms(s.start_time - root.start_time),
                   "duration_ms": _ms(s.end_time - s.start_time), "attributes": dict(s.attributes)}
                  for s in sorted(children, key=lambda s: s.start_time)],
    }


def _ms(ns: int) -> float:
    return round(ns / 1e6, 3)


TRACES = TraceStore()
# Its own provider rather than the global one, so importing the app never reconfigures the process.
PROVIDER = TracerProvider(sampler=ALWAYS_ON)
PROVIDER.add_span_processor(SimpleSpanProcessor(TRACES))
_tracer = PROVIDER.get_tracer("checkout-service")


@contextlib.contextmanager
def request_span(method: str, url_path: str, query: str, body):
    """Server span for one request. The route and status are set by `finish_request`."""
    attributes = {"http.request.method": method, "url.path": url_path}
    if query:
        attributes["url.query"] = query
    encoded = json.dumps(body)
    if len(encoded) <= MAX_BODY_BYTES:
        attributes[REQUEST_BODY] = encoded
    with _tracer.start_as_current_span(method, kind=trace.SpanKind.SERVER, attributes=attributes) as span:
        yield span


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
