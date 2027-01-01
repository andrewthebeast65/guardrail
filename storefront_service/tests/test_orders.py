"""The storefront against a stand-in for checkout. Needs no other service and no network."""
import http.server
import json
import threading
import time

import pytest
from fastapi.testclient import TestClient

from app import checkout_client
from app.main import app
from app.telemetry import TELEMETRY
from app.tracing import TRACES


@pytest.fixture
def checkout(monkeypatch):
    """A fake checkout on localhost. Set `answer` to (status, body) and `delay_s` to slow it down."""
    class Handler(http.server.BaseHTTPRequestHandler):
        def do_POST(self):
            fake.traceparents.append(self.headers["traceparent"])
            fake.requests.append(json.loads(self.rfile.read(int(self.headers["content-length"]))))
            time.sleep(fake.delay_s)
            status, body = fake.answer
            try:
                self.send_response(status)
                self.end_headers()
                self.wfile.write(json.dumps(body).encode())
            except OSError:
                pass  # the client gave up, as the timeout test wants

        def log_message(self, *_):
            pass

    fake = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    fake.answer, fake.delay_s, fake.requests, fake.traceparents = (200, {"total_cents": 1402}), 0, [], []
    threading.Thread(target=fake.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True).start()
    monkeypatch.setattr(checkout_client, "URL", f"http://127.0.0.1:{fake.server_port}")
    yield fake
    fake.shutdown()
    fake.server_close()


@pytest.fixture
def client():
    TELEMETRY.reset()
    TRACES.clear()
    return TestClient(app, raise_server_exceptions=False)


def order(client, sku="mug", **kw):
    return client.post("/orders", json={"lines": [{"sku": sku, "qty": 1}], **kw})


def test_order_is_priced_here_and_charged_by_checkout(client, checkout):
    resp = order(client, coupon="SAVE10")
    assert (resp.status_code, resp.json()) == (200, {"status": "placed", "total_cents": 1402})
    assert checkout.requests == [{"items": [{"sku": "mug", "qty": 1, "price_cents": 1299}], "coupon": "SAVE10"}]
    [trace] = client.get("/internal/traces").json()
    [span] = trace["spans"]
    assert span["attributes"]["peer.service"] == "checkout"
    assert span["attributes"]["app.caller.file"] == "app/main.py"


def test_checkout_continues_our_trace_and_we_continue_our_callers(client, checkout):
    trace_id = "ab" * 16
    checkout.answer = (500, {})
    client.post("/orders", json={"lines": [{"sku": "mug", "qty": 1}]},
                headers={"traceparent": f"00-{trace_id}-{'cd' * 8}-01"})
    [trace] = client.get("/internal/traces", params={"trace_id": trace_id}).json()
    [span] = trace["spans"]
    assert (trace["parent_id"], span["error"]) == ("cd" * 8, True)
    assert checkout.traceparents == [f"00-{trace_id}-{span['id']}-01"]
    [err] = client.get("/internal/errors").json()
    assert (err["trace_id"], err["span_id"]) == (trace_id, trace["span_id"])


def test_unknown_sku_never_reaches_checkout(client, checkout):
    assert order(client, sku="yacht").status_code == 422
    assert checkout.requests == [] and client.get("/internal/errors").json() == []


def test_checkout_refusing_the_order_is_the_clients_error(client, checkout):
    checkout.answer = (422, {})
    assert order(client).status_code == 422
    assert client.get("/internal/errors").json() == []


def test_checkout_failing_is_a_502_that_names_it(client, checkout):
    checkout.answer = (500, {})
    assert order(client).status_code == 502
    [err] = client.get("/internal/errors").json()
    assert err["type"] == "DependencyError"
    assert err["dependency"] == {"service": "checkout", "failure": "http_5xx"}
    assert err["frames"][-1]["file"] == "app/checkout_client.py"
    m = client.get("/internal/metrics").json()
    assert (m["errors"], m["healthy"]) == (1, True)


def test_timeout_and_unreachable_are_told_apart(client, checkout, monkeypatch):
    monkeypatch.setattr(checkout_client, "TIMEOUT_S", 0.05)
    checkout.delay_s = 0.3
    assert order(client).status_code == 502
    monkeypatch.setattr(checkout_client, "URL", "http://127.0.0.1:1")
    assert order(client).status_code == 502
    assert [e["dependency"]["failure"] for e in client.get("/internal/errors").json()] == ["timeout", "unreachable"]


def test_our_own_bad_request_is_our_bug(client, checkout):
    checkout.answer = (404, {})
    assert order(client).status_code == 500
    [err] = client.get("/internal/errors").json()
    assert "dependency" not in err


def test_prometheus_exports_routes_at_zero(client):
    text = client.get("/metrics").text
    assert 'http_requests_total{version="2.1.0",method="POST",path="/orders",code="502"} 0' in text
