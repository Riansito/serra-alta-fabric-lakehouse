"""Unit tests for Silver transformation logic extracted from nb_02_bronze_to_silver."""

from __future__ import annotations

import ast
from datetime import datetime
from decimal import Decimal
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.sql.window import Window

SILVER_NB_PATH = (
    Path(__file__).resolve().parent.parent
    / "fabric_workspace"
    / "notebooks"
    / "nb_02_bronze_to_silver.Notebook"
    / "notebook-content.py"
)


def _load_silver_functions() -> dict:
    """Extract pure helper constants and transform functions from the Fabric notebook."""
    source = SILVER_NB_PATH.read_text(encoding="utf-8")
    tree = ast.parse(source)

    target_assigns = {"STATE_MAP", "CITY_ACCENT_MAP"}
    target_funcs = {
        "clean_spaces",
        "normalize_state",
        "normalize_city",
        "deduplicate_latest",
        "transform_farms",
        "transform_products",
        "transform_stores",
        "transform_customers",
        "transform_order_items",
        "transform_payments",
    }

    selected_nodes = []
    for node in tree.body:
        if isinstance(node, ast.Assign):
            if any(isinstance(t, ast.Name) and t.id in target_assigns for t in node.targets):
                selected_nodes.append(node)
        elif isinstance(node, ast.FunctionDef) and node.name in target_funcs:
            selected_nodes.append(node)

    module = ast.Module(body=selected_nodes, type_ignores=[])
    namespace = {"DataFrame": DataFrame, "F": F, "Window": Window}
    exec(compile(module, filename=str(SILVER_NB_PATH), mode="exec"), namespace)
    return namespace


SILVER = _load_silver_functions()


def test_transform_customers_cleans_text_city_state_email_and_segment(spark: SparkSession) -> None:
    df = spark.createDataFrame(
        [
            (1, "  lucas   ferreira ", " LUCAS@GMAIL.COM ", "sao paulo", "São Paulo", " b2c "),
            (2, "MARIA COSTA", None, "florianopolis", "sc", "B2B"),
        ],
        ["customer_id", "full_name", "email", "city", "state", "customer_segment"],
    )

    out = {row["customer_id"]: row for row in SILVER["transform_customers"](df).collect()}

    assert out[1]["full_name"] == "Lucas Ferreira"
    assert out[1]["email"] == "lucas@gmail.com"
    assert out[1]["has_email"] is True
    assert out[1]["city"] == "São Paulo"
    assert out[1]["state"] == "SP"
    assert out[1]["customer_segment"] == "b2c"

    assert out[2]["full_name"] == "Maria Costa"
    assert out[2]["email"] is None
    assert out[2]["has_email"] is False
    assert out[2]["city"] == "Florianópolis"
    assert out[2]["state"] == "SC"
    assert out[2]["customer_segment"] == "cafeteria_b2b"


def test_transform_products_and_farms_standardize_categories_and_nulls(spark: SparkSession) -> None:
    df_prod = spark.createDataFrame(
        [
            (1, " gr250-bourbon ", "Café  Bourbon", "grãos", "media", Decimal("26.50"), Decimal("56.90")),
            (2, "acc-v60", "Coador V60", "acessórios", None, Decimal("92.00"), Decimal("189.90")),
        ],
        ["product_id", "sku", "product_name", "category", "roast_level", "unit_cost", "list_price"],
    )
    out_prod = {row["product_id"]: row for row in SILVER["transform_products"](df_prod).collect()}
    assert out_prod[1]["sku"] == "GR250-BOURBON"
    assert out_prod[1]["product_name"] == "Café Bourbon"
    assert out_prod[1]["category"] == "Grãos"
    assert out_prod[1]["roast_level"] == "Média"
    assert out_prod[2]["category"] == "Acessórios"
    assert out_prod[2]["roast_level"] == "N/A"

    df_farm = spark.createDataFrame(
        [(1, "Sítio Vale", "Caparaó", "es", "organico"), (2, "Sítio Terra", "Norte", "pr", None)],
        ["farm_id", "farm_name", "region", "state", "certification"],
    )
    out_farm = {row["farm_id"]: row for row in SILVER["transform_farms"](df_farm).collect()}
    assert out_farm[1]["state"] == "ES"
    assert out_farm[1]["certification"] == "Orgânico"
    assert out_farm[2]["state"] == "PR"
    assert out_farm[2]["certification"] == "Sem Certificação"


def test_transform_order_items_and_payments(spark: SparkSession) -> None:
    df_items = spark.createDataFrame(
        [(1, 2, Decimal("50.00"), None), (2, 3, Decimal("40.00"), Decimal("10.00"))],
        ["order_item_id", "quantity", "unit_price", "discount_amount"],
    )
    out_items = {row["order_item_id"]: row for row in SILVER["transform_order_items"](df_items).collect()}
    assert out_items[1]["discount_amount"] == Decimal("0.00")
    assert out_items[1]["gross_amount"] == Decimal("100.00")
    assert out_items[1]["net_amount"] == Decimal("100.00")
    assert out_items[2]["net_amount"] == Decimal("110.00")

    df_pay = spark.createDataFrame(
        [(1, "Credit Card", "APPROVED", Decimal("100.00"), Decimal("3.50"), datetime(2026, 12, 16, 10, 0))],
        ["payment_id", "payment_method", "payment_status", "amount", "gateway_fee", "paid_at"],
    )
    out_pay = SILVER["transform_payments"](df_pay).collect()[0]
    assert out_pay["payment_method"] == "credit_card"
    assert out_pay["payment_status"] == "approved"


def test_deduplicate_latest_keeps_newest_updated_at(spark: SparkSession) -> None:
    df = spark.createDataFrame(
        [
            (10, "paid", datetime(2026, 12, 16, 10, 0), datetime(2026, 12, 16, 12, 0)),
            (10, "shipped", datetime(2026, 12, 17, 9, 0), datetime(2026, 12, 17, 12, 0)),
            (11, "pending", datetime(2026, 12, 17, 8, 0), datetime(2026, 12, 17, 12, 0)),
        ],
        ["order_id", "order_status", "updated_at", "_ingestion_ts"],
    )
    out = {row["order_id"]: row["order_status"] for row in SILVER["deduplicate_latest"](df, "order_id").collect()}
    assert out == {10: "shipped", 11: "pending"}
