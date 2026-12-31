"""What the shop sells, and for how much."""
from .errors import InvalidInput

PRICES_CENTS = {"mug": 1299, "shirt": 1999, "poster": 899, "sticker": 299}


def price(sku: str) -> int:
    if sku not in PRICES_CENTS:
        raise InvalidInput(f"unknown sku {sku!r}")
    return PRICES_CENTS[sku]
