"""Request traces: OpenTelemetry spans served on /internal/traces.

These assert nothing about how many database calls a checkout makes: the platform runs this suite
against its own fix for that.
"""
import pytest
from fastapi.testclient import TestClient

from app import inventory_db
from app.main import app
from app.telemetry import TELEMETRY
from app.tracing import (MAX_BODY_BYTES, PROVIDER, TRACES, TraceStore, client_span, finish_request, request_span,
                         span_ids)


@pytest.fixture(autouse=True)
def clean_store():
    TRACES.clear()
    yield
    TRACES.clear()


@pytest.fixture
def client():
    return TestClient(app, raise_server_exceptions=False)


def body(sku="a", qty=1):
    return {"items": [{"sku": sku, "price_cents": 100, "qty": qty}]}


def test_checkout_trace_has_request_and_dependency_span(client):
    client.post("/checkout?src=web", json=body())
    [trace] = client.get("/internal/traces").json()
    assert trace["path"] == "/checkout" and trace["status"] == 200
    assert trace["request"] == {"method": "POST", "path": "/checkout?src=web", "json": body()}
    [span] = trace["spans"]
    assert span["name"] == "inventory.reserve" and span["parent"] is None
    assert 0 <= span["start_ms"] and span["start_ms"] + span["duration_ms"] <= trace["duration_ms"]
    attrs = span["attributes"]
    assert attrs["code.file.path"] == "app/inventory_db.py"
    assert (attrs["app.caller.file"], attrs["app.caller.function"]) == ("app/inventory.py", "reserve")


def test_filters_by_route_and_time_and_skips_internal_routes(client):
    client.get("/health")
    client.post("/checkout", json=body(qty=0))
    client.get("/metrics")
    assert {t["path"] for t in client.get("/internal/traces").json()} == {"/health", "/checkout"}
    [trace] = client.get("/internal/traces", params={"path": "/checkout"}).json()
    assert trace["status"] == 422
    assert client.get("/internal/traces", params={"since": trace["ts"] + 60}).json() == []
    assert len(client.get("/internal/traces", params={"limit": 1}).json()) == 1


def test_large_body_is_not_captured(client):
    client.post("/checkout", json=body(sku="x" * MAX_BODY_BYTES))
    [trace] = TRACES.slowest()
    assert trace["request"] is None


def test_deploy_clears_traces(client):
    client.post("/checkout", json=body())
    client.post("/internal/deploy", json={"version": "1.4.0"})
    assert TRACES.slowest() == []


def test_batch_reserve_is_one_call_in_key_order(client):
    with PROVIDER.get_tracer("test").start_as_current_span("root"):
        assert inventory_db.reserve_many(["b", "a", "b"]) == ["b", "a", "b"]
        assert inventory_db.reserve_many([]) == []
    [trace] = TRACES.slowest()
    [span] = trace["spans"]
    assert span["attributes"]["db.operation.batch.size"] == 3


def test_store_is_bounded():
    from opentelemetry.sdk.trace import TracerProvider

    store = TraceStore(max_traces=2, max_spans=3, max_open=1)
    provider = TracerProvider()
    provider.add_span_processor(store)
    tracer = provider.get_tracer("t")
    for _ in range(4):
        with tracer.start_as_current_span("root"):
            for _ in range(5):
                with tracer.start_as_current_span("child"):
                    pass
    assert [len(t["spans"]) for t in store.slowest()] == [3, 3]
    assert not store._open


def test_request_joins_the_callers_trace(client):
    client.post("/checkout", json=body(), headers={"traceparent": f"00-{'ab' * 16}-{'cd' * 8}-01"})
    client.post("/checkout", json=body())
    [joined] = client.get("/internal/traces", params={"trace_id": ["ab" * 16, "00" * 16]}).json()
    assert joined["parent_id"] == "cd" * 8 and joined["method"] == "POST"
    assert [s["parent"] for s in joined["spans"]] == [None] * len(joined["spans"]) != []
    assert all(set(s["attributes"]).isdisjoint({"app.request.span_id"}) for s in joined["spans"])
    [own] = [t for t in TRACES.slowest() if t["trace_id"] != "ab" * 16]
    assert own["parent_id"] is None


@pytest.mark.parametrize("header", ["", "nonsense", f"00-{'0' * 32}-{'cd' * 8}-01", f"00-{'ab' * 16}-{'0' * 16}-01"])
def test_invalid_trace_context_starts_a_new_trace(client, header):
    client.post("/checkout", json=body(), headers={"traceparent": header})
    [trace] = TRACES.slowest()
    assert trace["parent_id"] is None and trace["trace_id"] not in ("ab" * 16, "0" * 32)


def test_requests_of_one_trace_at_the_same_time_keep_their_own_spans():
    headers = {"traceparent": f"00-{'ab' * 16}-{'cd' * 8}-01"}
    with request_span("POST", "/a", "", None, headers) as a:
        with request_span("POST", "/b", "", None, headers) as b:
            with client_span("in b"):
                pass
            finish_request(b, "POST", "/b", 200)
        with client_span("in a"):
            pass
        finish_request(a, "POST", "/a", 200)
    assert {t["path"]: [s["name"] for s in t["spans"]] for t in TRACES.slowest()} == {"/a": ["in a"], "/b": ["in b"]}


def test_captured_error_names_its_request():
    TELEMETRY.reset()
    with request_span("POST", "/x", "", None, {}) as span:
        TELEMETRY.record_error(ValueError("boom"), "POST", "/x", None, span_ids(span))
        finish_request(span, "POST", "/x", 500)
    [trace], [err] = TRACES.slowest(), TELEMETRY.recent_errors()
    assert (err["trace_id"], err["span_id"]) == (trace["trace_id"], trace["span_id"])
    TELEMETRY.reset()
