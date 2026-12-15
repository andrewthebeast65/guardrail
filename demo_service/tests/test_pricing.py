import pytest
from fastapi.testclient import TestClient

from app import pricing
from app.errors import InvalidInput
from app.main import app


def test_total_with_known_coupon():
    out = pricing.total([{"sku": "a", "price_cents": 1000, "qty": 2}], "SAVE10")
    assert out["subtotal_cents"] == 2000
    assert out["discounted_cents"] == 1800
    assert out["total_cents"] == 1800 + 144


def test_no_coupon():
    assert pricing.apply_coupon(500, None) == 500


def test_bad_qty_is_invalid_input():
    with pytest.raises(InvalidInput):
        pricing.subtotal([{"sku": "a", "price_cents": 100, "qty": 0}])


def test_checkout_endpoint_ok():
    client = TestClient(app)
    resp = client.post("/checkout", json={"items": [{"sku": "a", "price_cents": 250, "qty": 4}]})
    assert resp.status_code == 200
    assert resp.json()["total_cents"] == 1080


def test_checkout_bad_qty_is_422():
    client = TestClient(app)
    resp = client.post("/checkout", json={"items": [{"sku": "a", "price_cents": 250, "qty": 0}]})
    assert resp.status_code == 422
