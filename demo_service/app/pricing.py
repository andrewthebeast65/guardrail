"""Pricing rules for the checkout service.

This module carries a deliberate latent bug for the remediation demo:
`apply_coupon` indexes COUPONS directly, so an unknown or expired coupon
code raises KeyError and the request fails with a 500.
"""
from .errors import InvalidInput

TAX_RATE_PCT = 8
COUPONS = {"SAVE10": 10, "WELCOME5": 5, "HALFOFF": 50}


def subtotal(items: list[dict]) -> int:
    total = 0
    for item in items:
        qty = int(item.get("qty", 0))
        price = int(item.get("price_cents", -1))
        if qty <= 0:
            raise InvalidInput(f"qty must be positive for sku {item.get('sku')!r}")
        if price < 0:
            raise InvalidInput(f"price_cents missing for sku {item.get('sku')!r}")
        total += qty * price
    return total


def apply_coupon(amount_cents: int, code: str | None) -> int:
    if not code:
        return amount_cents
    pct = COUPONS[code]
    return amount_cents - amount_cents * pct // 100


def total(items: list[dict], coupon: str | None = None) -> dict:
    sub = subtotal(items)
    discounted = apply_coupon(sub, coupon)
    tax = discounted * TAX_RATE_PCT // 100
    return {"subtotal_cents": sub, "discounted_cents": discounted,
            "tax_cents": tax, "total_cents": discounted + tax}
