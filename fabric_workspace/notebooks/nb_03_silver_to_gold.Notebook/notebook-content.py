# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "64931126-1f9c-484b-a142-c80af667e41d",
# META       "default_lakehouse_name": "data_lakehouse",
# META       "default_lakehouse_workspace_id": "ef7d0613-8bf4-49f8-a4e8-a0c17dbbc233",
# META       "known_lakehouses": [
# META         {
# META           "id": "64931126-1f9c-484b-a142-c80af667e41d"
# META         }
# META       ]
# META     },
# META     "warehouse": {
# META       "known_warehouses": []
# META     }
# META   }
# META }

# PARAMETERS CELL ********************

# Fabric Notebook: nb_03_silver_to_gold (Incremental via MERGE)
# Objetivo: Construir e manter de forma INCREMENTAL o modelo dimensional (Star Schema)
# na camada `gold` a partir da camada `silver`:
#   - 5 Dimensões: dim_date, dim_customers, dim_products (products + farms), dim_stores, dim_plans
#   - 3 Fatos: fact_sales, fact_payments, fact_subscriptions
#
# Como funciona a incrementalidade na Gold:
#   - Cada tabela Gold guarda `_gold_updated_at`.
#   - Nas execuções seguintes, o Notebook lê da `silver` apenas registros com
#     `_silver_updated_at > MAX(_gold_updated_at)` (incluindo tabelas pai/filho relacionadas),
#     preserva as surrogate keys existentes, gera novas keys sequenciais para novos registros
#     e aplica `MERGE INTO` na Gold.
#
# IMPORTANTE NO FABRIC:
# Marque a primeira célula de código (`execution_date = ""`) como "Parameter cell"
# (clique nos "..." da célula -> Toggle parameter cell).

# %%
# [PARAMETER CELL] -> No Fabric, marque esta célula como Parameter cell!
execution_date = ""


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


import json
from datetime import date, datetime, timedelta, timezone
from pyspark.sql import DataFrame, functions as F
from pyspark.sql.window import Window

spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", "true")

if not execution_date or not execution_date.strip():
    br_tz = timezone(timedelta(hours=-3))
    execution_date = datetime.now(br_tz).strftime("%Y-%m-%d")

ref_date_col = F.to_date(F.lit(execution_date))
print(f"Atualizando Star Schema Gold (incremental MERGE) para reference_date = {execution_date}")

spark.sql("CREATE SCHEMA IF NOT EXISTS gold")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


# %%
# ============================================================================
# HELPERS INCREMENTAIS (Watermark Gold, Surrogate Keys estáveis e Delta MERGE)
# ============================================================================

def get_last_gold_ts(table_name: str):
    """Retorna MAX(_gold_updated_at) da tabela Gold ou None na 1ª carga / migração."""
    if not spark.catalog.tableExists(table_name):
        return None
    df_existing = spark.table(table_name)
    if "_gold_updated_at" not in df_existing.columns:
        return None
    return df_existing.agg(F.max("_gold_updated_at")).collect()[0][0]


def assign_surrogate_key(
    df_batch: DataFrame,
    target_table: str,
    natural_key: str,
    surrogate_key: str,
) -> DataFrame:
    """Preserva surrogate keys existentes e gera novas keys sequenciais para novos registros."""
    if (
        spark.catalog.tableExists(target_table)
        and surrogate_key in spark.table(target_table).columns
        and "_gold_updated_at" in spark.table(target_table).columns
    ):
        df_existing = spark.table(target_table).select(natural_key, surrogate_key)
        max_key = df_existing.agg(F.coalesce(F.max(surrogate_key), F.lit(0))).collect()[0][0]

        df_joined = df_batch.alias("b").join(
            df_existing.alias("e"),
            F.col(f"b.{natural_key}") == F.col(f"e.{natural_key}"),
            "left",
        )

        df_existing_rows = (
            df_joined.filter(F.col(f"e.{surrogate_key}").isNotNull())
            .select("b.*", F.col(f"e.{surrogate_key}").cast("bigint").alias(surrogate_key))
        )
        df_new_rows = (
            df_joined.filter(F.col(f"e.{surrogate_key}").isNull())
            .select("b.*")
            .withColumn(
                surrogate_key,
                (F.lit(max_key) + F.row_number().over(Window.orderBy(natural_key))).cast("bigint"),
            )
        )
        return df_existing_rows.unionByName(df_new_rows)

    return df_batch.withColumn(
        surrogate_key,
        F.row_number().over(Window.orderBy(natural_key)).cast("bigint"),
    )


def merge_to_gold(df_ready: DataFrame, target_table: str, merge_key: str) -> dict:
    """Cria a tabela na 1ª execução ou executa MERGE incremental nas próximas."""
    if df_ready.isEmpty():
        print(f"[SKIP] Sem alterações para {target_table}")
        return {"table": target_table, "status": "skipped_no_changes", "rows": 0}

    row_count = df_ready.count()
    df_with_ts = df_ready.withColumn("_gold_updated_at", F.current_timestamp())

    if (
        not spark.catalog.tableExists(target_table)
        or "_gold_updated_at" not in spark.table(target_table).columns
    ):
        (
            df_with_ts.write
            .format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .saveAsTable(target_table)
        )
        action = "created"
    else:
        view_name = f"vw_gold_src_{target_table.replace('.', '_')}"
        df_with_ts.createOrReplaceTempView(view_name)
        spark.sql(f"""
            MERGE INTO {target_table} AS target
            USING {view_name} AS source
            ON target.{merge_key} = source.{merge_key}
            WHEN MATCHED THEN
                UPDATE SET *
            WHEN NOT MATCHED THEN
                INSERT *
        """)
        action = "merged"

    print(f"[OK] {target_table}: {row_count} linha(s) ({action})")
    return {"table": target_table, "status": action, "rows": row_count}


results = []

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================================
# 1. DIMENSÃO CALENDÁRIO: gold.dim_date (criada uma vez se não existir)
# ============================================================================
if not spark.catalog.tableExists("gold.dim_date") or "_gold_updated_at" not in spark.table("gold.dim_date").columns:
    start_date = date(2022, 1, 1)
    end_date = date(2027, 12, 31)
    num_days = (end_date - start_date).days + 1

    month_names_pt = {
        1: "Janeiro", 2: "Fevereiro", 3: "Março", 4: "Abril",
        5: "Maio", 6: "Junho", 7: "Julho", 8: "Agosto",
        9: "Setembro", 10: "Outubro", 11: "Novembro", 12: "Dezembro",
    }
    day_names_pt = {
        1: "Domingo", 2: "Segunda-feira", 3: "Terça-feira", 4: "Quarta-feira",
        5: "Quinta-feira", 6: "Sexta-feira", 7: "Sábado",
    }

    df_dates = (
        spark.range(num_days)
        .select(F.expr(f"date_add(DATE '{start_date.isoformat()}', CAST(id AS INT))").alias("full_date"))
    )
    month_map_expr = F.create_map(*[x for k, v in month_names_pt.items() for x in (F.lit(k), F.lit(v))])
    day_map_expr = F.create_map(*[x for k, v in day_names_pt.items() for x in (F.lit(k), F.lit(v))])

    df_dim_date = (
        df_dates
        .withColumn("date_key", F.date_format("full_date", "yyyyMMdd").cast("int"))
        .withColumn("year", F.year("full_date"))
        .withColumn("quarter", F.quarter("full_date"))
        .withColumn("month", F.month("full_date"))
        .withColumn("month_name_pt", month_map_expr[F.month("full_date")])
        .withColumn("year_month", F.date_format("full_date", "yyyy-MM"))
        .withColumn("day_of_month", F.dayofmonth("full_date"))
        .withColumn("day_of_week", F.dayofweek("full_date"))
        .withColumn("day_name_pt", day_map_expr[F.dayofweek("full_date")])
        .withColumn("is_weekend", F.dayofweek("full_date").isin(1, 7))
        .withColumn("_gold_updated_at", F.current_timestamp())
        .select(
            "date_key", "full_date", "year", "quarter", "month",
            "month_name_pt", "year_month", "day_of_month", "day_of_week",
            "day_name_pt", "is_weekend", "_gold_updated_at",
        )
    )
    df_dim_date.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("gold.dim_date")
    cnt_dates = df_dim_date.count()
    print(f"[OK] gold.dim_date: {cnt_dates} linha(s) (created)")
    results.append({"table": "gold.dim_date", "status": "created", "rows": cnt_dates})
else:
    print("[SKIP] gold.dim_date já existe e está populada.")
    results.append({"table": "gold.dim_date", "status": "skipped_static", "rows": 0})


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================================
# 2. DIMENSÃO CLIENTES (Incremental): gold.dim_customers
# ============================================================================
last_ts = get_last_gold_ts("gold.dim_customers")
df_cust_src = spark.table("silver.customers")
if last_ts is not None:
    df_cust_src = df_cust_src.filter(F.col("_silver_updated_at") > F.lit(last_ts))

age_expr = F.floor(F.months_between(ref_date_col, F.col("birth_date")) / 12)
df_cust_prep = (
    df_cust_src
    .withColumn("age_years", age_expr.cast("int"))
    .withColumn(
        "age_group",
        F.when(F.col("birth_date").isNull(), F.lit("Não Informado"))
        .when(age_expr < 25, F.lit("Até 24 anos"))
        .when(age_expr <= 34, F.lit("25 a 34 anos"))
        .when(age_expr <= 44, F.lit("35 a 44 anos"))
        .when(age_expr <= 54, F.lit("45 a 54 anos"))
        .otherwise(F.lit("55+ anos")),
    )
    .withColumn("created_date", F.to_date("created_at"))
)
df_cust_keyed = assign_surrogate_key(df_cust_prep, "gold.dim_customers", "customer_id", "customer_key")
df_dim_customers = df_cust_keyed.select(
    "customer_key", "customer_id", "full_name", "email", "has_email",
    "birth_date", "age_years", "age_group", "city", "state",
    "customer_segment", "created_date",
)
results.append(merge_to_gold(df_dim_customers, "gold.dim_customers", "customer_id"))


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================================
# 3. DIMENSÃO PRODUTOS (products + farms, Incremental): gold.dim_products
# ============================================================================
last_ts = get_last_gold_ts("gold.dim_products")
df_prod_all = spark.table("silver.products")
df_farm_all = spark.table("silver.farms")

if last_ts is not None:
    changed_prod_ids = df_prod_all.filter(F.col("_silver_updated_at") > F.lit(last_ts)).select("product_id")
    changed_farm_ids = df_farm_all.filter(F.col("_silver_updated_at") > F.lit(last_ts)).select("farm_id")
    affected_from_farms = df_prod_all.join(changed_farm_ids, "farm_id", "inner").select("product_id")
    affected_prod_ids = changed_prod_ids.union(affected_from_farms).distinct()
    df_prod_src = df_prod_all.join(affected_prod_ids, "product_id", "inner")
else:
    df_prod_src = df_prod_all

df_prod_prep = (
    df_prod_src.alias("p")
    .join(df_farm_all.alias("f"), F.col("p.farm_id") == F.col("f.farm_id"), "left")
    .select(
        F.col("p.product_id"),
        F.col("p.sku"),
        F.col("p.product_name"),
        F.col("p.category"),
        F.col("p.roast_level"),
        F.col("p.weight_grams"),
        F.col("p.unit_cost"),
        F.col("p.list_price"),
        F.col("p.is_active"),
        F.coalesce(F.col("f.farm_name"), F.lit("Não Aplicável")).alias("farm_name"),
        F.coalesce(F.col("f.region"), F.lit("Não Aplicável")).alias("farm_region"),
        F.coalesce(F.col("f.state"), F.lit("N/A")).alias("farm_state"),
        F.col("f.altitude_meters").alias("farm_altitude_meters"),
        F.coalesce(F.col("f.certification"), F.lit("Não Aplicável")).alias("farm_certification"),
    )
)
df_prod_keyed = assign_surrogate_key(df_prod_prep, "gold.dim_products", "product_id", "product_key")
df_dim_products = df_prod_keyed.select(
    "product_key", "product_id", "sku", "product_name", "category", "roast_level",
    "weight_grams", "unit_cost", "list_price", "is_active",
    "farm_name", "farm_region", "farm_state", "farm_altitude_meters", "farm_certification",
)
results.append(merge_to_gold(df_dim_products, "gold.dim_products", "product_id"))


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================================
# 4. DIMENSÃO LOJAS / CANAIS (Incremental): gold.dim_stores
# ============================================================================
last_ts = get_last_gold_ts("gold.dim_stores")
df_store_src = spark.table("silver.stores")
if last_ts is not None:
    df_store_src = df_store_src.filter(F.col("_silver_updated_at") > F.lit(last_ts))

df_store_keyed = assign_surrogate_key(df_store_src, "gold.dim_stores", "store_id", "store_key")
df_dim_stores = df_store_keyed.select(
    "store_key", "store_id", "store_code", "store_name", "channel", "city", "state", "opened_at",
)
results.append(merge_to_gold(df_dim_stores, "gold.dim_stores", "store_id"))


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


# ============================================================================
# 5. DIMENSÃO PLANOS DE ASSINATURA (Incremental): gold.dim_plans
# ============================================================================
last_ts = get_last_gold_ts("gold.dim_plans")
df_plan_src = spark.table("silver.subscription_plans")
if last_ts is not None:
    df_plan_src = df_plan_src.filter(F.col("_silver_updated_at") > F.lit(last_ts))

df_plan_keyed = assign_surrogate_key(df_plan_src, "gold.dim_plans", "plan_id", "plan_key")
df_dim_plans = df_plan_keyed.select(
    "plan_key", "plan_id", "plan_name", "billing_cycle", "monthly_price", "bags_per_delivery", "is_active",
)
results.append(merge_to_gold(df_dim_plans, "gold.dim_plans", "plan_id"))


# Recarrega dimensões Gold atualizadas para lookup das surrogate keys nas Fatos
dim_c = spark.table("gold.dim_customers").select("customer_key", "customer_id")
dim_p = spark.table("gold.dim_products").select("product_key", "product_id", "unit_cost")
dim_s = spark.table("gold.dim_stores").select("store_key", "store_id")
dim_pl = spark.table("gold.dim_plans").select("plan_key", "plan_id", "monthly_price")

df_orders_all = spark.table("silver.orders")
df_items_all = spark.table("silver.order_items")
df_payments_all = spark.table("silver.payments")
df_subs_all = spark.table("silver.subscriptions")
df_subscriptions = spark.table("silver.subscriptions")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================================
# 6. FATO VENDAS (Incremental MERGE): gold.fact_sales
#    Captura pedidos alterados (ex: mudou order_status) OU itens novos/alterados
# ============================================================================
last_ts = get_last_gold_ts("gold.fact_sales")
if last_ts is not None:
    changed_orders = df_orders_all.filter(F.col("_silver_updated_at") > F.lit(last_ts)).select("order_id")
    changed_items_orders = df_items_all.filter(F.col("_silver_updated_at") > F.lit(last_ts)).select("order_id")
    affected_order_ids = changed_orders.union(changed_items_orders).distinct()
    df_items_src = df_items_all.join(affected_order_ids, "order_id", "inner")
    df_orders_for_sales = df_orders_all.join(affected_order_ids, "order_id", "inner")
else:
    df_items_src = df_items_all
    df_orders_for_sales = df_orders_all

df_fact_sales = (
    df_items_src.alias("oi")
    .join(df_orders_for_sales.alias("o"), F.col("oi.order_id") == F.col("o.order_id"), "inner")
    .join(dim_c.alias("dc"), F.col("o.customer_id") == F.col("dc.customer_id"), "left")
    .join(dim_p.alias("dp"), F.col("oi.product_id") == F.col("dp.product_id"), "left")
    .join(dim_s.alias("ds"), F.col("o.store_id") == F.col("ds.store_id"), "left")
    .withColumn("order_date_key", F.date_format(F.col("o.order_date"), "yyyyMMdd").cast("int"))
    .withColumn("total_cost", (F.col("oi.quantity") * F.col("dp.unit_cost")).cast("decimal(12,2)"))
    .withColumn("estimated_margin", (F.col("oi.net_amount") - (F.col("oi.quantity") * F.col("dp.unit_cost"))).cast("decimal(12,2)"))
    .withColumn("is_subscription_order", F.col("o.subscription_id").isNotNull())
    .withColumn("is_valid_sale", ~F.col("o.order_status").isin("cancelled"))
    .select(
        F.col("oi.order_item_id"),
        F.col("oi.order_id"),
        F.col("dc.customer_key"),
        F.col("dp.product_key"),
        F.col("ds.store_key"),
        "order_date_key",
        F.col("o.order_date").alias("order_timestamp"),
        F.col("o.order_status"),
        "is_subscription_order",
        F.col("o.subscription_id"),
        "is_valid_sale",
        F.col("oi.quantity"),
        F.col("oi.unit_price"),
        F.col("dp.unit_cost"),
        F.col("oi.gross_amount"),
        F.col("oi.discount_amount"),
        F.col("oi.net_amount"),
        "total_cost",
        "estimated_margin",
    )
)
results.append(merge_to_gold(df_fact_sales, "gold.fact_sales", "order_item_id"))


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================================
# 7. FATO PAGAMENTOS (Incremental MERGE): gold.fact_payments
# ============================================================================
last_ts = get_last_gold_ts("gold.fact_payments")
if last_ts is not None:
    changed_pay_orders = df_payments_all.filter(F.col("_silver_updated_at") > F.lit(last_ts)).select("order_id")
    changed_orders_pay = df_orders_all.filter(F.col("_silver_updated_at") > F.lit(last_ts)).select("order_id")
    affected_pay_order_ids = changed_pay_orders.union(changed_orders_pay).distinct()
    df_pay_src = df_payments_all.join(affected_pay_order_ids, "order_id", "inner")
    df_orders_for_pay = df_orders_all.join(affected_pay_order_ids, "order_id", "inner")
else:
    df_pay_src = df_payments_all
    df_orders_for_pay = df_orders_all

df_fact_payments = (
    df_pay_src.alias("pay")
    .join(df_orders_for_pay.alias("o"), F.col("pay.order_id") == F.col("o.order_id"), "inner")
    .join(dim_c.alias("dc"), F.col("o.customer_id") == F.col("dc.customer_id"), "left")
    .join(dim_s.alias("ds"), F.col("o.store_id") == F.col("ds.store_id"), "left")
    .withColumn(
        "payment_date_key",
        F.date_format(F.coalesce(F.col("pay.paid_at"), F.col("o.order_date")), "yyyyMMdd").cast("int"),
    )
    .withColumn("order_date_key", F.date_format(F.col("o.order_date"), "yyyyMMdd").cast("int"))
    .withColumn(
        "net_settled_amount",
        F.when(F.col("pay.payment_status") == "approved", F.col("pay.amount") - F.col("pay.gateway_fee"))
        .otherwise(F.lit(0))
        .cast("decimal(12,2)"),
    )
    .select(
        F.col("pay.payment_id"),
        F.col("pay.order_id"),
        F.col("dc.customer_key"),
        F.col("ds.store_key"),
        "payment_date_key",
        "order_date_key",
        F.col("pay.payment_method"),
        F.col("pay.payment_status"),
        F.col("pay.installments"),
        F.col("pay.amount").alias("payment_amount"),
        F.col("pay.gateway_fee"),
        "net_settled_amount",
        F.col("pay.paid_at"),
    )
)
results.append(merge_to_gold(df_fact_payments, "gold.fact_payments", "payment_id"))


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================================
# 8. FATO ASSINATURAS (Incremental MERGE): gold.fact_subscriptions
# ============================================================================
last_ts = get_last_gold_ts("gold.fact_subscriptions")
if last_ts is not None:
    changed_sub_ids = df_subs_all.filter(F.col("_silver_updated_at") > F.lit(last_ts)).select("subscription_id")
    changed_plan_ids = spark.table("silver.subscription_plans").filter(
        F.col("_silver_updated_at") > F.lit(last_ts)
    ).select("plan_id")
    affected_from_plans = df_subs_all.join(changed_plan_ids, "plan_id", "inner").select("subscription_id")
    affected_sub_ids = changed_sub_ids.union(affected_from_plans).distinct()
    df_subs_src = df_subs_all.join(affected_sub_ids, "subscription_id", "inner")
else:
    df_subs_src = df_subs_all

df_fact_subscriptions = (
    df_subs_src.alias("sub")
    .join(dim_c.alias("dc"), F.col("sub.customer_id") == F.col("dc.customer_id"), "left")
    .join(dim_pl.alias("dpl"), F.col("sub.plan_id") == F.col("dpl.plan_id"), "left")
    .withColumn("start_date_key", F.date_format(F.col("sub.started_at"), "yyyyMMdd").cast("int"))
    .withColumn("cancel_date_key", F.date_format(F.col("sub.cancelled_at"), "yyyyMMdd").cast("int"))
    .withColumn(
        "mrr_amount",
        F.when(F.col("sub.status") == "active", F.col("dpl.monthly_price"))
        .otherwise(F.lit(0))
        .cast("decimal(10,2)"),
    )
    .withColumn(
        "tenure_days",
        F.datediff(F.coalesce(F.col("sub.cancelled_at"), ref_date_col), F.col("sub.started_at")),
    )
    .select(
        F.col("sub.subscription_id"),
        F.col("dc.customer_key"),
        F.col("dpl.plan_key"),
        "start_date_key",
        "cancel_date_key",
        F.col("sub.status"),
        F.col("sub.started_at"),
        F.col("sub.cancelled_at"),
        F.col("dpl.monthly_price").alias("plan_monthly_price"),
        "mrr_amount",
        "tenure_days",
    )
)
results.append(merge_to_gold(df_fact_subscriptions, "gold.fact_subscriptions", "subscription_id"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

print("\nResumo Silver -> Gold (Incremental):")
for r in results:
    print(r)

notebookutils.notebook.exit(json.dumps({"reference_date": execution_date, "tables": results}))


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
