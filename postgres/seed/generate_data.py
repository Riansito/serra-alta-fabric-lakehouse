"""
Serra Alta Coffee Co. - Realistic PostgreSQL Seed & Incremental Generator.

Populates the 9 OLTP tables in PostgreSQL/Neon with:
- Realistic, non-uniform business distributions across stores, categories, and dates
- Seasonal trends (growth + weekend physical store spikes + Black Friday week)
- Intentional, realistic data quality quirks (mixed casing, whitespace, nulls,
  state/city variations, payment retries) to be cleansed in Fabric Silver layer
- Pipelined batch inserts (psycopg3 executemany) for fast execution over TLS
- Support for both initial historical load and daily incremental updates
"""

from __future__ import annotations

import argparse
import os
import random
from datetime import date, datetime, timedelta
from decimal import Decimal, ROUND_HALF_UP
from typing import Any

import psycopg
from dotenv import load_dotenv
from faker import Faker

fake = Faker("pt_BR")


def money(val: float | Decimal) -> Decimal:
    return Decimal(str(val)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


def classify_sku_category(sku: str) -> str:
    """Map product SKU prefix to normalized product category key."""
    if "GR1K" in sku:
        return "grains_1kg"
    if "GR250" in sku:
        return "grains_250g"
    if "CAP" in sku:
        return "capsules"
    return "accessories"


def exec_many_returning_ids(
    cur: psycopg.Cursor[Any],
    sql: str,
    rows: list[tuple[Any, ...]],
) -> list[int]:
    """Execute a pipelined INSERT ... RETURNING id and collect all returned IDs."""
    if not rows:
        return []
    cur.executemany(sql, rows, returning=True)
    ids: list[int] = []
    while True:
        row = cur.fetchone()
        if row is not None:
            ids.append(row[0])
        if not cur.nextset():
            break
    return ids


def messy_text(text: str, rng: random.Random, allow_double_space: bool = True) -> str:
    """Apply realistic human/OLTP text inconsistencies."""
    roll = rng.random()
    result = text
    if roll < 0.14:
        result = result.lower()
    elif roll < 0.24:
        result = result.upper()
    elif roll < 0.30:
        result = f"  {result} "
    elif allow_double_space and roll < 0.35 and " " in result:
        result = result.replace(" ", "  ", 1)
    return result


def messy_state(uf: str, rng: random.Random) -> str:
    full_names = {
        "SP": "São Paulo",
        "MG": "Minas Gerais",
        "RJ": "Rio de Janeiro",
        "PR": "Paraná",
        "BA": "Bahia",
        "RS": "Rio Grande do Sul",
        "SC": "Santa Catarina",
        "ES": "Espírito Santo",
        "DF": "Distrito Federal",
    }
    roll = rng.random()
    if roll < 0.72:
        return uf
    if roll < 0.88:
        return uf.lower()
    return full_names.get(uf, uf)


def messy_city(city: str, rng: random.Random) -> str:
    roll = rng.random()
    if roll < 0.72:
        return city
    if roll < 0.84:
        return city.lower()
    if roll < 0.92:
        return city.upper()
    replacements = str.maketrans("ãáâéêíóôõúçÃÁÂÉÊÍÓÔÕÚÇ", "aaaeeioooucAAAEEIOOOUC")
    return city.translate(replacements)


def messy_email(name: str, rng: random.Random) -> str | None:
    if rng.random() < 0.045:
        return None
    clean = (
        name.strip()
        .lower()
        .translate(str.maketrans("ãáâéêíóôõúç", "aaaeeiooouc"))
    )
    parts = [p for p in clean.split() if p.isalpha()]
    handle = ".".join(parts[:2]) if len(parts) >= 2 else (parts[0] if parts else "cliente")
    domain = rng.choice(["gmail.com", "hotmail.com", "outlook.com", "yahoo.com.br", "uol.com.br"])
    email = f"{handle}{rng.randint(1, 999)}@{domain}"
    roll = rng.random()
    if roll < 0.12:
        return email.upper()
    if roll < 0.20:
        return f" {email} "
    return email


def seed_reference_data(cur: psycopg.Cursor[Any], base_ts: datetime) -> dict[str, Any]:
    """Insert farms, products, stores, and subscription_plans in batches."""
    farms_data = [
        ("Fazenda Serra Negra", "Sul de Minas", "MG", 1250, "Rainforest Alliance", base_ts, base_ts),
        ("Sítio Pedra Branca", "Alta Mogiana", "SP", 1120, "Orgânico", base_ts, base_ts),
        ("Fazenda Cachoeira Alta", "Chapada Diamantina", "BA", 1380, "UTZ Certified", base_ts, base_ts),
        ("Sítio Vale das Neblinas", "Caparaó", "es", 1440, "organico", base_ts, base_ts),
        ("Fazenda Mantiqueira Ouro", "Mantiqueira de Minas", "MG", 1310, "Fair Trade", base_ts, base_ts),
        ("Sítio Terra Vermelha", "Norte Pioneiro", "PR", 920, None, base_ts, base_ts),
        ("Fazenda Cerrado Vivo", "Cerrado Mineiro", "mg", 1060, "  BSCA  ", base_ts, base_ts),
        ("Fazenda Flor da Serra", "Matas de Minas", "MG", 1180, "Rainforest Alliance", base_ts, base_ts),
    ]
    farm_ids = exec_many_returning_ids(
        cur,
        """
        INSERT INTO farms (farm_name, region, state, altitude_meters, certification, created_at, updated_at)
        VALUES (%s, %s, %s, %s, %s, %s, %s)
        RETURNING farm_id
        """,
        farms_data,
    )

    products_catalog = [
        (0, "GR250-BOURBON", "Serra Negra Bourbon Amarelo 250g", "Grãos", "Média", 250, 26.50, 56.90, 18.0),
        (1, "GR250-CATUAI", "Pedra Branca Catuaí Vermelho 250g", "grãos", "media", 250, 25.00, 54.90, 16.0),
        (2, "GR250-GEISHA", "Microlote Chapada Geisha 250g", "Grãos", "Clara", 250, 44.00, 89.90, 4.5),
        (3, "GR250-CAPARAO", "Neblinas Fermentado 250g", "Grãos", "clara", 250, 34.50, 74.90, 7.0),
        (4, "GR250-MANTIQ", "Mantiqueira Frutado 250g", "Grãos", "MÉDIA ", 250, 29.00, 62.90, 11.0),
        (5, "GR250-CLASS", "Blend da Casa Terra Vermelha 250g", "GRÃOS", "Escura", 250, 21.50, 46.90, 20.0),
        (6, "GR250-CERRAD", "Cerrado Chocolate & Caramelo 250g", "Grãos", "Média", 250, 24.50, 52.90, 15.0),
        (7, "GR250-DECAF", "Flor da Serra Descafeinado 250g", "Grãos", "Escura ", 250, 28.00, 59.90, 5.5),
        (0, "GR1K-BOURBON", "Serra Negra Bourbon Amarelo 1kg", "Grãos", "Média", 1000, 89.00, 189.90, 6.0),
        (5, "GR1K-ESPRESSO", "Blend Espresso Barista 1kg", "Grãos", "Escura", 1000, 74.00, 159.90, 9.0),
        (6, "GR1K-CERRADO", "Cerrado Mineiro Tradicional 1kg", "grãos", "Média", 1000, 82.00, 174.90, 7.5),
        (1, "GR1K-ORGANICO", "Pedra Branca Orgânico 1kg", "Grãos", "media", 1000, 96.00, 204.90, 4.0),
        (0, "CAP-INTENS", "Cápsulas Serra Negra Intenso (10un)", "Cápsulas", "Escura", 55, 14.50, 34.90, 14.0),
        (6, "CAP-CREMOS", "Cápsulas Cerrado Cremoso (10un)", "Capsulas", "Média", 55, 14.00, 33.90, 15.0),
        (4, "CAP-SUAVE", "Cápsulas Mantiqueira Suave (10un)", "Cápsulas", "Clara", 55, 15.50, 36.90, 9.0),
        (7, "CAP-DECAF", "Cápsulas Descafeinado (10un)", "Cápsulas", "Média", 55, 16.00, 38.90, 5.0),
        (None, "ACC-V60-CER", "Coador Hario V60 Cerâmica 02", "Acessórios", None, 420, 92.00, 189.90, 3.2),
        (None, "ACC-FILT-V60", "Filtro de Papel V60-02 (100un)", "acessórios", None, 180, 18.00, 39.90, 10.0),
        (None, "ACC-MOEDOR", "Moedor Manual Inox Precisão", "Acessórios", None, 580, 175.00, 369.90, 2.0),
        (None, "ACC-PRENSA", "Prensa Francesa Vidro Borossilicato 600ml", "Acessórios", None, 490, 68.00, 149.90, 3.8),
        (None, "ACC-CHALEIRA", "Chaleira Bico de Ganso Inox 800ml", "Acessórios", None, 650, 130.00, 279.90, 1.8),
        (None, "ACC-BALANCA", "Balança Digital com Timer Barista", "ACESSÓRIOS", None, 340, 105.00, 229.90, 2.2),
        (None, "ACC-COPO-TERM", "Copo Térmico Serra Alta 350ml", "Acessórios", None, 260, 48.00, 109.90, 4.5),
        (None, "ACC-CANECA", "Caneca Cerâmica Artesanal 280ml", "Acessórios", None, 310, 32.00, 74.90, 5.0),
    ]

    product_rows = [
        (
            farm_ids[farm_idx] if farm_idx is not None else None,
            sku,
            pname,
            cat,
            roast,
            weight,
            money(cost),
            money(price),
            True,
            base_ts,
            base_ts,
        )
        for farm_idx, sku, pname, cat, roast, weight, cost, price, _ in products_catalog
    ]
    product_ids = exec_many_returning_ids(
        cur,
        """
        INSERT INTO products (
            farm_id, sku, product_name, category, roast_level,
            weight_grams, unit_cost, list_price, is_active, created_at, updated_at
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        RETURNING product_id
        """,
        product_rows,
    )
    products_meta = [
        {
            "product_id": pid,
            "sku": sku,
            "category_norm": classify_sku_category(sku),
            "list_price": Decimal(str(price)),
            "pop_weight": pop_weight,
        }
        for pid, (_, sku, _, _, _, _, _, price, pop_weight) in zip(
            product_ids, products_catalog, strict=True
        )
    ]

    stores_data = [
        ("ECOM-BR", "Serra Alta E-commerce", "ecommerce", "São Paulo", "SP", date(2023, 3, 10), base_ts),
        ("SP-JARD", "Loja Conceito Jardins", "physical_store", "São Paulo", "SP", date(2022, 6, 15), base_ts),
        ("BH-SAVA", "Cafeteria & Loja Savassi", "physical_store", "Belo Horizonte", "MG", date(2023, 9, 1), base_ts),
        ("SP-PINH", "Loja Pinheiros", "physical_store", "São Paulo", "SP", date(2024, 4, 20), base_ts),
        ("MKT-AMZ", "Marketplace Parceiro", "marketplace", None, None, date(2024, 11, 5), base_ts),
        ("B2B-DIR", "Vendas B2B Cafeterias", "b2b_direct", "São Paulo", "SP", date(2023, 1, 18), base_ts),
    ]
    store_ids = exec_many_returning_ids(
        cur,
        """
        INSERT INTO stores (store_code, store_name, channel, city, state, opened_at, updated_at)
        VALUES (%s, %s, %s, %s, %s, %s, %s)
        RETURNING store_id
        """,
        stores_data,
    )
    stores_meta = [
        {"store_id": sid, "store_code": code, "channel": channel}
        for sid, (code, _, channel, _, _, _, _) in zip(store_ids, stores_data, strict=True)
    ]

    plans_data = [
        ("Clube Explorador", "monthly", Decimal("69.90"), 1, True, base_ts),
        ("Clube Barista", "monthly", Decimal("124.90"), 2, True, base_ts),
        ("Clube Mestre Microlotes", "monthly", Decimal("199.90"), 2, True, base_ts),
        ("Clube Trimestral Casa", "quarterly", Decimal("114.90"), 2, True, base_ts),
    ]
    plan_ids = exec_many_returning_ids(
        cur,
        """
        INSERT INTO subscription_plans (
            plan_name, billing_cycle, monthly_price, bags_per_delivery, is_active, updated_at
        )
        VALUES (%s, %s, %s, %s, %s, %s)
        RETURNING plan_id
        """,
        plans_data,
    )
    plans_meta = [
        {"plan_id": pid, "plan_name": pname, "bags": bags, "price": mprice}
        for pid, (pname, _, mprice, bags, _, _) in zip(plan_ids, plans_data, strict=True)
    ]

    return {
        "farm_ids": farm_ids,
        "products": products_meta,
        "stores": stores_meta,
        "plans": plans_meta,
    }


def generate_customers(
    cur: psycopg.Cursor[Any],
    rng: random.Random,
    count: int,
    start_dt: date,
    end_dt: date,
) -> list[dict[str, Any]]:
    city_state_pool = [
        ("São Paulo", "SP", 0.34),
        ("Belo Horizonte", "MG", 0.16),
        ("Rio de Janeiro", "RJ", 0.12),
        ("Curitiba", "PR", 0.08),
        ("Campinas", "SP", 0.07),
        ("Porto Alegre", "RS", 0.06),
        ("Florianópolis", "SC", 0.05),
        ("Brasília", "DF", 0.05),
        ("Salvador", "BA", 0.04),
        ("Vitória", "ES", 0.03),
    ]
    cities = [c[0] for c in city_state_pool]
    states = [c[1] for c in city_state_pool]
    weights = [c[2] for c in city_state_pool]

    b2b_prefixes = ["Café", "Padaria", "Bistrô", "Empório", "Restaurante", "Confeitaria", "Hotel"]
    b2b_suffixes = ["Central", "do Parque", "Paulista", "Savassi", "Aurora", "Vila Rica", "Botânico", "Mineiro"]

    span_days = max((end_dt - start_dt).days, 1)
    rows_to_insert: list[tuple[Any, ...]] = []
    meta_records: list[dict[str, Any]] = []

    for _ in range(count):
        is_b2b = rng.random() < 0.10
        idx = rng.choices(range(len(cities)), weights=weights, k=1)[0]
        city_clean = cities[idx]
        state_clean = states[idx]

        if is_b2b:
            raw_name = f"{rng.choice(b2b_prefixes)} {rng.choice(b2b_suffixes)} {fake.last_name()}"
            seg = rng.choice(["cafeteria_b2b", "cafeteria_b2b", "CAFETERIA_B2B", "b2b"])
            birth_dt = None
        else:
            raw_name = f"{fake.first_name()} {fake.last_name()}"
            seg = rng.choice(["b2c", "b2c", "b2c", "B2C", " b2c "])
            birth_dt = None if rng.random() < 0.08 else fake.date_of_birth(minimum_age=20, maximum_age=68)

        created_day = start_dt + timedelta(days=rng.randint(0, span_days))
        created_ts = datetime.combine(created_day, datetime.min.time()) + timedelta(
            hours=rng.randint(8, 21), minutes=rng.randint(0, 59), seconds=rng.randint(0, 59)
        )

        rows_to_insert.append(
            (
                messy_text(raw_name, rng),
                messy_email(raw_name, rng),
                birth_dt,
                messy_city(city_clean, rng),
                messy_state(state_clean, rng),
                seg,
                created_ts,
                created_ts,
            )
        )
        meta_records.append({"is_b2b": is_b2b, "created_at": created_ts})

    cids = exec_many_returning_ids(
        cur,
        """
        INSERT INTO customers (
            full_name, email, birth_date, city, state, customer_segment, created_at, updated_at
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
        RETURNING customer_id
        """,
        rows_to_insert,
    )
    for rec, cid in zip(meta_records, cids, strict=True):
        rec["customer_id"] = cid
    return meta_records


def pick_products_for_store(
    products: list[dict[str, Any]],
    store_code: str,
    is_b2b: bool,
    rng: random.Random,
    num_items: int,
) -> list[dict[str, Any]]:
    weights: list[float] = []
    for p in products:
        w = float(p["pop_weight"])
        cat = p["category_norm"]
        if store_code == "B2B-DIR" or is_b2b:
            if cat == "grains_1kg":
                w *= 9.0
            elif cat == "grains_250g":
                w *= 0.8
            elif cat == "capsules":
                w *= 0.2
            else:
                w *= 0.4
        elif store_code == "SP-JARD":
            if cat == "accessories":
                w *= 2.8
            elif "GEISHA" in p["sku"] or "CAPARAO" in p["sku"] or "MANTIQ" in p["sku"]:
                w *= 2.4
        elif store_code == "MKT-AMZ":
            if cat == "capsules":
                w *= 2.2
            elif cat == "accessories":
                w *= 0.7
            elif "GEISHA" in p["sku"]:
                w *= 0.3
        elif store_code == "BH-SAVA":
            if cat == "grains_250g":
                w *= 1.6
        weights.append(max(w, 0.05))

    chosen: list[dict[str, Any]] = []
    chosen_ids: set[int] = set()
    for _ in range(num_items * 3):
        candidate = rng.choices(products, weights=weights, k=1)[0]
        if candidate["product_id"] not in chosen_ids:
            chosen.append(candidate)
            chosen_ids.add(candidate["product_id"])
            if len(chosen) == num_items:
                break
    return chosen


def build_order_spec(
    rng: random.Random,
    customer_id: int,
    is_b2b: bool,
    store: dict[str, Any],
    products: list[dict[str, Any]],
    order_ts: datetime,
    reference_end_date: date,
    subscription_id: int | None = None,
) -> dict[str, Any]:
    store_code = store["store_code"]
    age_days = (reference_end_date - order_ts.date()).days

    if age_days >= 8:
        order_status = rng.choices(
            ["delivered", "cancelled", "shipped"],
            weights=[0.88, 0.09, 0.03],
            k=1,
        )[0]
        status_lag_hours = rng.randint(48, 144)
    elif age_days >= 3:
        order_status = rng.choices(
            ["delivered", "shipped", "roasting", "paid", "cancelled"],
            weights=[0.35, 0.32, 0.18, 0.08, 0.07],
            k=1,
        )[0]
        status_lag_hours = rng.randint(12, 60)
    else:
        order_status = rng.choices(
            ["pending", "paid", "roasting", "shipped", "delivered", "cancelled"],
            weights=[0.22, 0.35, 0.22, 0.10, 0.06, 0.05],
            k=1,
        )[0]
        status_lag_hours = rng.randint(0, 12)

    if store["channel"] == "physical_store" and order_status != "cancelled" and age_days >= 1:
        order_status = "delivered"
        status_lag_hours = rng.randint(0, 2)

    order_updated = min(
        order_ts + timedelta(hours=status_lag_hours),
        datetime.combine(reference_end_date, datetime.max.time().replace(microsecond=0)),
    )

    order_row = (customer_id, store["store_id"], subscription_id, order_status, order_ts, order_updated)

    if subscription_id is not None:
        num_items = rng.choice([1, 2])
    elif store_code == "B2B-DIR":
        num_items = rng.randint(1, 4)
    elif store_code == "ECOM-BR":
        num_items = rng.choices([1, 2, 3, 4], weights=[0.42, 0.34, 0.17, 0.07], k=1)[0]
    else:
        num_items = rng.choices([1, 2, 3], weights=[0.55, 0.33, 0.12], k=1)[0]

    chosen_products = pick_products_for_store(products, store_code, is_b2b, rng, num_items)
    is_black_friday = date(2026, 11, 23) <= order_ts.date() <= date(2026, 11, 30)

    order_total = Decimal("0.00")
    item_rows: list[tuple[Any, ...]] = []

    for p in chosen_products:
        if subscription_id is not None:
            qty = rng.choice([1, 2])
        elif store_code == "B2B-DIR" or (is_b2b and p["category_norm"] == "grains_1kg"):
            qty = rng.randint(4, 16)
        elif p["category_norm"] == "capsules":
            qty = rng.choices([1, 2, 3, 4], weights=[0.35, 0.35, 0.20, 0.10], k=1)[0]
        elif p["category_norm"] == "accessories":
            qty = 1
        else:
            qty = rng.choices([1, 2, 3], weights=[0.65, 0.25, 0.10], k=1)[0]

        base_price = p["list_price"]
        if store_code == "MKT-AMZ":
            unit_price = money(base_price * Decimal("1.04"))
        elif store_code == "SP-JARD" and p["category_norm"] == "accessories":
            unit_price = money(base_price * Decimal("1.02"))
        else:
            unit_price = base_price

        gross = unit_price * qty

        discount_val: Decimal | None
        if subscription_id is not None:
            discount_val = money(gross * Decimal("0.12"))
        elif store_code == "B2B-DIR" and qty >= 5:
            pct = Decimal(str(rng.choice([0.08, 0.10, 0.12, 0.15])))
            discount_val = money(gross * pct)
        elif is_black_friday and store_code in ("ECOM-BR", "SP-JARD", "SP-PINH", "BH-SAVA"):
            pct = Decimal(str(rng.choice([0.10, 0.15, 0.20])))
            discount_val = money(gross * pct)
        elif store["channel"] == "physical_store" and rng.random() < 0.25:
            discount_val = None
        elif rng.random() < 0.18:
            discount_val = money(gross * Decimal(str(rng.choice([0.05, 0.08]))))
        else:
            discount_val = Decimal("0.00")

        net_item = gross - (discount_val or Decimal("0.00"))
        order_total += net_item
        item_rows.append((p["product_id"], qty, unit_price, discount_val, order_ts))

    if store_code == "B2B-DIR":
        method_raw = rng.choices(["boleto", "pix", "credit_card"], weights=[0.45, 0.35, 0.20], k=1)[0]
    elif store["channel"] == "physical_store":
        method_raw = rng.choices(
            ["credit_card", "pix", "Credit Card", "PIX"], weights=[0.50, 0.35, 0.08, 0.07], k=1
        )[0]
    else:
        method_raw = rng.choices(
            ["credit_card", "pix", "boleto", "PIX", "Credit Card"],
            weights=[0.48, 0.34, 0.08, 0.05, 0.05],
            k=1,
        )[0]

    method_norm = method_raw.lower().replace(" ", "_")

    def compute_fee(m_norm: str, amt: Decimal, inst: int) -> Decimal:
        if m_norm == "pix":
            rate = Decimal("0.0099") if store_code != "MKT-AMZ" else Decimal("0.0250")
            return money(amt * rate)
        if m_norm == "boleto":
            return money(Decimal("3.49"))
        base_rate = Decimal("0.0319") + Decimal("0.0045") * max(inst - 1, 0)
        if store_code == "MKT-AMZ":
            base_rate += Decimal("0.0800")
        return money(amt * base_rate)

    if method_norm == "credit_card":
        if order_total >= Decimal("300"):
            installments = rng.choice([2, 3, 4, 6])
        elif order_total >= Decimal("140"):
            installments = rng.choice([1, 2, 3])
        else:
            installments = 1
    else:
        installments = 1

    payment_rows: list[tuple[Any, ...]] = []
    if order_status == "pending":
        fee = compute_fee(method_norm, order_total, installments)
        payment_rows.append((method_raw, installments, order_total, fee, "pending", None, order_ts))
    elif order_status == "cancelled":
        if rng.random() < 0.60:
            p_status, paid_at = "refused", None
        else:
            p_status, paid_at = "refunded", order_ts + timedelta(minutes=rng.randint(2, 20))
        fee = compute_fee(method_norm, order_total, installments)
        payment_rows.append((method_raw, installments, order_total, fee, p_status, paid_at, order_updated))
    else:
        if method_norm == "credit_card" and rng.random() < 0.06:
            fee_fail = compute_fee("credit_card", order_total, installments)
            payment_rows.append(
                (method_raw, installments, order_total, fee_fail, "refused", None, order_ts + timedelta(minutes=1))
            )
            retry_paid_at = order_ts + timedelta(minutes=rng.randint(5, 35))
            fee_retry = compute_fee("pix", order_total, 1)
            payment_rows.append(("pix", 1, order_total, fee_retry, "approved", retry_paid_at, retry_paid_at))
        else:
            paid_at = order_ts + timedelta(minutes=rng.randint(1, 25))
            fee = compute_fee(method_norm, order_total, installments)
            payment_rows.append((method_raw, installments, order_total, fee, "approved", paid_at, paid_at))

    return {"order_row": order_row, "items": item_rows, "payments": payment_rows}


def flush_order_specs(cur: psycopg.Cursor[Any], order_specs: list[dict[str, Any]]) -> None:
    if not order_specs:
        return
    order_ids = exec_many_returning_ids(
        cur,
        """
        INSERT INTO orders (customer_id, store_id, subscription_id, order_status, order_date, updated_at)
        VALUES (%s, %s, %s, %s, %s, %s)
        RETURNING order_id
        """,
        [spec["order_row"] for spec in order_specs],
    )

    all_items: list[tuple[Any, ...]] = []
    all_payments: list[tuple[Any, ...]] = []
    for oid, spec in zip(order_ids, order_specs, strict=True):
        for item in spec["items"]:
            all_items.append((oid, *item))
        for pay in spec["payments"]:
            all_payments.append((oid, *pay))

    cur.executemany(
        """
        INSERT INTO order_items (order_id, product_id, quantity, unit_price, discount_amount, updated_at)
        VALUES (%s, %s, %s, %s, %s, %s)
        """,
        all_items,
    )
    cur.executemany(
        """
        INSERT INTO payments (
            order_id, payment_method, installments, amount, gateway_fee, payment_status, paid_at, updated_at
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
        """,
        all_payments,
    )


def run_initial_seed(conn: psycopg.Connection[Any], seed_value: int = 42) -> None:
    rng = random.Random(seed_value)
    Faker.seed(seed_value)

    hist_start = date(2026, 8, 15)
    hist_end = date(2026, 12, 15)
    base_ts = datetime(2026, 8, 15, 8, 0, 0)

    with conn.cursor() as cur:
        meta = seed_reference_data(cur, base_ts)
        customers = generate_customers(cur, rng, count=360, start_dt=hist_start, end_dt=hist_end)

        b2c_customers = [c for c in customers if not c["is_b2b"]]
        rng.shuffle(b2c_customers)

        sub_rows: list[tuple[Any, ...]] = []
        sub_meta: list[dict[str, Any]] = []
        for cust in b2c_customers[:95]:
            plan = rng.choices(meta["plans"], weights=[0.42, 0.34, 0.14, 0.10], k=1)[0]
            cust_start = cust["created_at"].date()
            start_sub = min(cust_start + timedelta(days=rng.randint(0, 20)), hist_end - timedelta(days=5))
            status = rng.choices(["active", "paused", "cancelled"], weights=[0.72, 0.12, 0.16], k=1)[0]
            cancelled_at = None
            upd_date = start_sub
            if status == "cancelled":
                max_span = max((hist_end - start_sub).days, 2)
                cancelled_at = start_sub + timedelta(days=rng.randint(1, max_span))
                upd_date = cancelled_at
            elif status == "paused":
                max_span = max((hist_end - start_sub).days, 2)
                upd_date = start_sub + timedelta(days=rng.randint(1, max_span))

            created_ts = datetime.combine(start_sub, datetime.min.time()) + timedelta(hours=rng.randint(9, 20))
            upd_ts = datetime.combine(upd_date, datetime.min.time()) + timedelta(hours=rng.randint(9, 20))

            sub_rows.append(
                (cust["customer_id"], plan["plan_id"], status, start_sub, cancelled_at, created_ts, upd_ts)
            )
            sub_meta.append(
                {
                    "customer_id": cust["customer_id"],
                    "started_at": start_sub,
                    "cancelled_at": cancelled_at,
                    "status": status,
                }
            )

        sub_ids = exec_many_returning_ids(
            cur,
            """
            INSERT INTO subscriptions (customer_id, plan_id, status, started_at, cancelled_at, created_at, updated_at)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            RETURNING subscription_id
            """,
            sub_rows,
        )
        for rec, sid in zip(sub_meta, sub_ids, strict=True):
            rec["subscription_id"] = sid

        stores = meta["stores"]
        ecom_store = next(s for s in stores if s["store_code"] == "ECOM-BR")
        b2b_store = next(s for s in stores if s["store_code"] == "B2B-DIR")
        b2c_stores = [s for s in stores if s["store_code"] != "B2B-DIR"]
        b2c_store_weights = [0.46, 0.18, 0.15, 0.12, 0.09]

        order_specs: list[dict[str, Any]] = []
        grain_250g = [p for p in meta["products"] if p["category_norm"] == "grains_250g"]

        for sub in sub_meta:
            cycle_dt = sub["started_at"]
            end_limit = sub["cancelled_at"] or hist_end
            while cycle_dt <= end_limit:
                if sub["status"] == "paused" and cycle_dt > hist_end - timedelta(days=25):
                    break
                order_ts = datetime.combine(cycle_dt, datetime.min.time()) + timedelta(
                    hours=rng.randint(6, 10), minutes=rng.randint(0, 59)
                )
                order_specs.append(
                    build_order_spec(
                        rng=rng,
                        customer_id=sub["customer_id"],
                        is_b2b=False,
                        store=ecom_store,
                        products=grain_250g,
                        order_ts=order_ts,
                        reference_end_date=hist_end,
                        subscription_id=sub["subscription_id"],
                    )
                )
                cycle_dt += timedelta(days=30)

        b2b_customers = [c for c in customers if c["is_b2b"]]
        current_day = hist_start
        day_index = 0
        while current_day <= hist_end:
            is_weekend = current_day.weekday() >= 5
            is_black_friday = date(2026, 11, 23) <= current_day <= date(2026, 11, 30)

            base_orders = 8 + (day_index // 25) * 2
            if is_weekend:
                base_orders += 4
            if is_black_friday:
                base_orders = int(base_orders * 2.1)

            daily_orders = rng.randint(max(base_orders - 2, 4), base_orders + 4)

            for _ in range(daily_orders):
                if not is_weekend and b2b_customers and rng.random() < 0.08:
                    cust = rng.choice(b2b_customers)
                    store = b2b_store
                    hour = rng.randint(8, 17)
                else:
                    eligible_b2c = [c for c in b2c_customers if c["created_at"].date() <= current_day]
                    if not eligible_b2c:
                        eligible_b2c = b2c_customers
                    cust = rng.choice(eligible_b2c)
                    w = list(b2c_store_weights)
                    if is_weekend:
                        w[1] *= 1.5
                        w[2] *= 1.4
                        w[3] *= 1.4
                    store = rng.choices(b2c_stores, weights=w, k=1)[0]
                    hour = rng.randint(9, 21) if store["channel"] == "physical_store" else rng.randint(7, 23)

                order_ts = datetime.combine(current_day, datetime.min.time()) + timedelta(
                    hours=hour, minutes=rng.randint(0, 59), seconds=rng.randint(0, 59)
                )
                order_specs.append(
                    build_order_spec(
                        rng=rng,
                        customer_id=cust["customer_id"],
                        is_b2b=cust["is_b2b"],
                        store=store,
                        products=meta["products"],
                        order_ts=order_ts,
                        reference_end_date=hist_end,
                        subscription_id=None,
                    )
                )

            current_day += timedelta(days=1)
            day_index += 1

        flush_order_specs(cur, order_specs)

    conn.commit()


def run_incremental_day(conn: psycopg.Connection[Any], target_date: date) -> None:
    """Simulate a new operational day (new customers, order updates, new orders)."""
    seed_val = int(target_date.strftime("%Y%m%d"))
    rng = random.Random(seed_val)
    Faker.seed(seed_val)

    with conn.cursor() as cur:
        cur.execute("SELECT product_id, sku, category, list_price FROM products WHERE is_active = TRUE")
        products = [
            {
                "product_id": pid,
                "sku": sku,
                "category_norm": classify_sku_category(sku),
                "list_price": price,
                "pop_weight": 10.0,
            }
            for pid, sku, _cat, price in cur.fetchall()
        ]

        cur.execute("SELECT store_id, store_code, channel FROM stores")
        stores = [{"store_id": r[0], "store_code": r[1], "channel": r[2]} for r in cur.fetchall()]

        new_customers = generate_customers(cur, rng, count=rng.randint(3, 7), start_dt=target_date, end_dt=target_date)

        cur.execute(
            """
            SELECT order_id, order_status
            FROM orders
            WHERE order_status IN ('pending', 'paid', 'roasting', 'shipped')
            ORDER BY order_date DESC
            LIMIT 12
            """
        )
        next_status = {
            "pending": "paid",
            "paid": "roasting",
            "roasting": "shipped",
            "shipped": "delivered",
        }
        upd_ts = datetime.combine(target_date, datetime.min.time()) + timedelta(hours=11, minutes=30)
        for oid, st in cur.fetchall():
            if rng.random() < 0.7:
                new_st = next_status[st]
                cur.execute(
                    "UPDATE orders SET order_status = %s, updated_at = %s WHERE order_id = %s",
                    (new_st, upd_ts, oid),
                )
                if st == "pending" and new_st == "paid":
                    cur.execute(
                        """
                        UPDATE payments
                        SET payment_status = 'approved', paid_at = %s, updated_at = %s
                        WHERE order_id = %s AND payment_status = 'pending'
                        """,
                        (upd_ts, upd_ts, oid),
                    )

        cur.execute("SELECT customer_id, customer_segment FROM customers")
        all_custs = [
            {"customer_id": r[0], "is_b2b": "b2b" in r[1].lower()}
            for r in cur.fetchall()
        ]
        all_custs.extend([{"customer_id": c["customer_id"], "is_b2b": c["is_b2b"]} for c in new_customers])

        order_specs: list[dict[str, Any]] = []
        for _ in range(rng.randint(12, 20)):
            cust = rng.choice(all_custs)
            store = next(s for s in stores if s["store_code"] == "B2B-DIR") if cust["is_b2b"] else rng.choice(
                [s for s in stores if s["store_code"] != "B2B-DIR"]
            )
            order_ts = datetime.combine(target_date, datetime.min.time()) + timedelta(
                hours=rng.randint(8, 21), minutes=rng.randint(0, 59)
            )
            order_specs.append(
                build_order_spec(
                    rng=rng,
                    customer_id=cust["customer_id"],
                    is_b2b=cust["is_b2b"],
                    store=store,
                    products=products,
                    order_ts=order_ts,
                    reference_end_date=target_date,
                )
            )

        flush_order_specs(cur, order_specs)

    conn.commit()


def main() -> None:
    load_dotenv()
    parser = argparse.ArgumentParser(description="Seed Serra Alta Coffee Co. OLTP Postgres database.")
    parser.add_argument("--mode", choices=["initial", "incremental"], default="initial")
    parser.add_argument(
        "--date",
        type=str,
        default=date.today().isoformat(),
        help="Target YYYY-MM-DD for incremental mode",
    )
    args = parser.parse_args()

    db_url = os.getenv("DATABASE_URL")
    if not db_url:
        raise RuntimeError("DATABASE_URL environment variable is not set.")

    with psycopg.connect(db_url) as conn:
        if args.mode == "initial":
            run_initial_seed(conn)
            print("Initial historical seed completed successfully.")
        else:
            run_incremental_day(conn, date.fromisoformat(args.date))
            print(f"Incremental seed for {args.date} completed successfully.")


if __name__ == "__main__":
    main()
