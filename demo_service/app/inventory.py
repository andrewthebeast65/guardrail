"""Inventory reservation.

This module carries a deliberate N+1 for the remediation demo: `reserve` makes one database round
trip per item, so a slow inventory database slows a checkout in proportion to the basket size.
"""
from . import inventory_db


def reserve(items: list[dict]) -> list[str]:
    reserved = []
    for item in items:
        sku = inventory_db.reserve(item.get("sku", "?"))
        reserved.append(sku)
    return reserved
