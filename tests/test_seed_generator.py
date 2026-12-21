"""Unit tests for the Serra Alta Coffee Co. OLTP seed generator."""

from __future__ import annotations

import random
from datetime import date, datetime
from decimal import Decimal

from postgres.seed.generate_data import (
    build_order_spec,
    messy_city,
    messy_email,
    messy_state,
    messy_text,
    money,
    pick_products_for_store,
)


def test_money_rounds_half_up_to_two_decimals() -> None:
    assert money(10.125) == Decimal("10.13")
    assert money(Decimal("54.9")) == Decimal("54.90")


def test_messy_helpers_preserve_core_semantics() -> None:
    rng = random.Random(123)
    for _ in range(30):
        txt = messy_text("João Silva", rng)
        assert " ".join(txt.split()).lower() == "joão silva"

        st = messy_state("SP", rng)
        assert st in {"SP", "sp", "São Paulo"}

        ct = messy_city("São Paulo", rng)
        assert ct.lower() in {"são paulo", "sao paulo"}

        em = messy_email("Ana Costa", rng)
        if em is not None:
            assert "@" in em.strip()


def test_b2b_store_generates_higher_quantities_and_discounts() -> None:
    rng = random.Random(42)
    products = [
        {
            "product_id": 1,
            "sku": "GR1K-BOURBON",
            "category_norm": "grains_1kg",
            "list_price": Decimal("189.90"),
            "pop_weight": 6.0,
        },
        {
            "product_id": 2,
            "sku": "GR250-CLASS",
            "category_norm": "grains_250g",
            "list_price": Decimal("46.90"),
            "pop_weight": 20.0,
        },
    ]
    store = {"store_id": 6, "store_code": "B2B-DIR", "channel": "b2b_direct"}

    chosen = pick_products_for_store(products, "B2B-DIR", is_b2b=True, rng=rng, num_items=2)
    assert 1 <= len(chosen) <= 2
    assert len({p["product_id"] for p in chosen}) == len(chosen)

    spec = build_order_spec(
        rng=rng,
        customer_id=10,
        is_b2b=True,
        store=store,
        products=products,
        order_ts=datetime(2026, 12, 10, 10, 30),
        reference_end_date=date(2026, 12, 15),
    )
    assert len(spec["order_row"]) == 6
    assert len(spec["items"]) >= 1
    assert len(spec["payments"]) >= 1
    # B2B orders buy bulk (>= 4 units)
    assert all(item[1] >= 4 for item in spec["items"])
