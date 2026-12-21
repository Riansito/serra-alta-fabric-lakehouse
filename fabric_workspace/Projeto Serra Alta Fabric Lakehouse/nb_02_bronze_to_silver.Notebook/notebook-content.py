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

# Fabric Notebook: nb_02_bronze_to_silver
# Objetivo: Ler incrementalmente a partição `_ingestion_date = execution_date`
# das tabelas `bronze.*`, aplicar limpeza, padronização de textos/UFs/nulos,
# deduplicação pela chave primária e fazer MERGE (Upsert) nas tabelas `silver.*`.
#
# IMPORTANTE NO FABRIC:
# Marque a primeira célula de código (`execution_date = ""`) como "Parameter cell"
# (clique nos "..." da célula -> Toggle parameter cell).

# %%
# [PARAMETER CELL] -> No Fabric, marque esta célula como Parameter cell!
# Deixe "" para usar a data de hoje (horário de Brasília -03:00), ou informe "YYYY-MM-DD" (ex: "2026-12-16").
execution_date = ""

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# %%
import json
from datetime import datetime, timedelta, timezone
from pyspark.sql import DataFrame, functions as F
from pyspark.sql.window import Window

spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", "true")

if not execution_date or not execution_date.strip():
    br_tz = timezone(timedelta(hours=-3))
    execution_date = datetime.now(br_tz).strftime("%Y-%m-%d")

print(f"Processando lote Bronze -> Silver para execution_date = {execution_date}")

spark.sql("CREATE SCHEMA IF NOT EXISTS silver")



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# %%
# Helpers reutilizáveis de padronização para a camada Silver

STATE_MAP = {
    "sp": "SP", "sao paulo": "SP", "são paulo": "SP",
    "mg": "MG", "minas gerais": "MG",
    "rj": "RJ", "rio de janeiro": "RJ",
    "pr": "PR", "parana": "PR", "paraná": "PR",
    "ba": "BA", "bahia": "BA",
    "rs": "RS", "rio grande do sul": "RS",
    "sc": "SC", "santa catarina": "SC",
    "es": "ES", "espirito santo": "ES", "espírito santo": "ES",
    "df": "DF", "distrito federal": "DF",
}

CITY_ACCENT_MAP = {
    "Sao Paulo": "São Paulo",
    "Florianopolis": "Florianópolis",
    "Brasilia": "Brasília",
    "Vitoria": "Vitória",
}


def clean_spaces(col_name: str):
    """Remove espaços nas pontas e colapsa espaços duplos internos."""
    return F.regexp_replace(F.trim(F.col(col_name)), r"\s+", " ")


def normalize_state(col_name: str, default_val: str = "Não Informado"):
    """Padroniza UF e nomes de estados por extenso para sigla de 2 letras."""
    key_col = F.lower(clean_spaces(col_name))
    expr = F.lit(None).cast("string")
    for raw_k, uf in STATE_MAP.items():
        expr = F.when(key_col == raw_k, F.lit(uf)).otherwise(expr)
    return F.coalesce(expr, F.upper(clean_spaces(col_name)), F.lit(default_val))


def normalize_city(col_name: str, default_val: str = "Não Informado"):
    """Padroniza capitalização e restaura acentuação comum de cidades."""
    titled = F.initcap(clean_spaces(col_name))
    expr = titled
    for unaccented, accented in CITY_ACCENT_MAP.items():
        expr = F.when(expr == unaccented, F.lit(accented)).otherwise(expr)
    return F.coalesce(expr, F.lit(default_val))


def deduplicate_latest(df: DataFrame, pk_col: str) -> DataFrame:
    """Mantém somente a versão mais recente por chave primária."""
    w = Window.partitionBy(pk_col).orderBy(
        F.col("updated_at").desc(),
        F.col("_ingestion_ts").desc(),
    )
    return (
        df.withColumn("_rn", F.row_number().over(w))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )


def strip_bronze_metadata(df: DataFrame) -> DataFrame:
    """Remove metadados da Bronze e adiciona timestamp de atualização na Silver."""
    bronze_cols = ["_ingestion_date", "_ingestion_ts", "_source_system", "_source_file"]
    existing = [c for c in bronze_cols if c in df.columns]
    return df.drop(*existing).withColumn("_silver_updated_at", F.current_timestamp())


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# %%
# Funções de transformação específicas por tabela (regras de negócio e limpeza)

def transform_farms(df: DataFrame) -> DataFrame:
    cert_clean = F.lower(clean_spaces("certification"))
    cert_norm = (
        F.when(F.col("certification").isNull(), F.lit("Sem Certificação"))
        .when(cert_clean.isin("organico", "orgânico"), F.lit("Orgânico"))
        .otherwise(clean_spaces("certification"))
    )
    return (
        df.withColumn("farm_name", clean_spaces("farm_name"))
        .withColumn("region", clean_spaces("region"))
        .withColumn("state", normalize_state("state"))
        .withColumn("certification", cert_norm)
    )


def transform_products(df: DataFrame) -> DataFrame:
    cat_lower = F.lower(clean_spaces("category"))
    cat_norm = (
        F.when(cat_lower.isin("grãos", "graos"), F.lit("Grãos"))
        .when(cat_lower.isin("cápsulas", "capsulas"), F.lit("Cápsulas"))
        .when(cat_lower.isin("acessórios", "acessorios"), F.lit("Acessórios"))
        .otherwise(F.initcap(clean_spaces("category")))
    )

    roast_lower = F.lower(clean_spaces("roast_level"))
    roast_norm = (
        F.when(F.col("roast_level").isNull(), F.lit("N/A"))
        .when(roast_lower.isin("media", "média"), F.lit("Média"))
        .when(roast_lower == "clara", F.lit("Clara"))
        .when(roast_lower == "escura", F.lit("Escura"))
        .otherwise(F.initcap(clean_spaces("roast_level")))
    )

    return (
        df.withColumn("sku", F.upper(clean_spaces("sku")))
        .withColumn("product_name", clean_spaces("product_name"))
        .withColumn("category", cat_norm)
        .withColumn("roast_level", roast_norm)
        .withColumn("unit_cost", F.col("unit_cost").cast("decimal(10,2)"))
        .withColumn("list_price", F.col("list_price").cast("decimal(10,2)"))
    )


def transform_stores(df: DataFrame) -> DataFrame:
    return (
        df.withColumn("store_code", F.upper(clean_spaces("store_code")))
        .withColumn("store_name", clean_spaces("store_name"))
        .withColumn("channel", F.lower(clean_spaces("channel")))
        .withColumn("city", normalize_city("city", default_val="Digital / Nacional"))
        .withColumn("state", normalize_state("state", default_val="BR"))
    )


def transform_customers(df: DataFrame) -> DataFrame:
    seg_clean = F.lower(clean_spaces("customer_segment"))
    seg_norm = (
        F.when(seg_clean.isin("b2b", "cafeteria_b2b"), F.lit("cafeteria_b2b"))
        .otherwise(F.lit("b2c"))
    )
    email_clean = F.lower(F.trim(F.col("email")))
    return (
        df.withColumn("full_name", F.initcap(clean_spaces("full_name")))
        .withColumn("email", email_clean)
        .withColumn("has_email", F.col("email").isNotNull())
        .withColumn("city", normalize_city("city"))
        .withColumn("state", normalize_state("state"))
        .withColumn("customer_segment", seg_norm)
    )


def transform_subscription_plans(df: DataFrame) -> DataFrame:
    return (
        df.withColumn("plan_name", clean_spaces("plan_name"))
        .withColumn("billing_cycle", F.lower(clean_spaces("billing_cycle")))
        .withColumn("monthly_price", F.col("monthly_price").cast("decimal(10,2)"))
    )


def transform_subscriptions(df: DataFrame) -> DataFrame:
    return (
        df.withColumn("status", F.lower(clean_spaces("status")))
        .withColumn("started_at", F.to_date("started_at"))
        .withColumn("cancelled_at", F.to_date("cancelled_at"))
    )


def transform_orders(df: DataFrame) -> DataFrame:
    return (
        df.withColumn("order_status", F.lower(clean_spaces("order_status")))
        .withColumn("order_date", F.col("order_date").cast("timestamp"))
    )


def transform_order_items(df: DataFrame) -> DataFrame:
    discount_clean = F.coalesce(F.col("discount_amount"), F.lit(0)).cast("decimal(10,2)")
    unit_price_clean = F.col("unit_price").cast("decimal(10,2)")
    gross_expr = (F.col("quantity") * unit_price_clean).cast("decimal(12,2)")
    net_expr = (gross_expr - discount_clean).cast("decimal(12,2)")
    return (
        df.withColumn("unit_price", unit_price_clean)
        .withColumn("discount_amount", discount_clean)
        .withColumn("gross_amount", gross_expr)
        .withColumn("net_amount", net_expr)
    )


def transform_payments(df: DataFrame) -> DataFrame:
    method_norm = F.lower(F.regexp_replace(clean_spaces("payment_method"), r"\s+", "_"))
    return (
        df.withColumn("payment_method", method_norm)
        .withColumn("payment_status", F.lower(clean_spaces("payment_status")))
        .withColumn("amount", F.col("amount").cast("decimal(10,2)"))
        .withColumn("gateway_fee", F.col("gateway_fee").cast("decimal(10,2)"))
        .withColumn("paid_at", F.col("paid_at").cast("timestamp"))
    )


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# %%
# Mapeamento das 9 tabelas: (nome_tabela, chave_primaria, funcao_transformacao)
SILVER_PIPELINE_CONFIG = [
    ("farms", "farm_id", transform_farms),
    ("products", "product_id", transform_products),
    ("stores", "store_id", transform_stores),
    ("customers", "customer_id", transform_customers),
    ("subscription_plans", "plan_id", transform_subscription_plans),
    ("subscriptions", "subscription_id", transform_subscriptions),
    ("orders", "order_id", transform_orders),
    ("order_items", "order_item_id", transform_order_items),
    ("payments", "payment_id", transform_payments),
]

results = []

for table_name, pk_col, transform_fn in SILVER_PIPELINE_CONFIG:
    bronze_table = f"bronze.{table_name}"
    silver_table = f"silver.{table_name}"

    if not spark.catalog.tableExists(bronze_table):
        print(f"[SKIP] Tabela {bronze_table} ainda não existe.")
        results.append({"table": silver_table, "status": "skipped_no_bronze", "rows": 0})
        continue

    # Partition pruning: lê apenas a partição da data de execução na Bronze
    df_bronze_batch = (
        spark.table(bronze_table)
        .filter(F.col("_ingestion_date") == F.to_date(F.lit(execution_date)))
    )

    if df_bronze_batch.isEmpty():
        print(f"[SKIP] Sem registros em {bronze_table} para _ingestion_date = {execution_date}")
        results.append({"table": silver_table, "status": "skipped_empty_partition", "rows": 0})
        continue

    df_dedup = deduplicate_latest(df_bronze_batch, pk_col)
    df_clean = strip_bronze_metadata(transform_fn(df_dedup))
    batch_count = df_clean.count()

    if not spark.catalog.tableExists(silver_table):
        df_clean.write.format("delta").mode("overwrite").saveAsTable(silver_table)
        action = "created"
    else:
        view_name = f"vw_silver_src_{table_name}"
        df_clean.createOrReplaceTempView(view_name)
        spark.sql(f"""
            MERGE INTO {silver_table} AS target
            USING {view_name} AS source
            ON target.{pk_col} = source.{pk_col}
            WHEN MATCHED AND source.updated_at >= target.updated_at THEN
                UPDATE SET *
            WHEN NOT MATCHED THEN
                INSERT *
        """)
        action = "merged"

    print(f"[OK] {silver_table}: {batch_count} linha(s) processada(s) ({action})")
    results.append({"table": silver_table, "status": action, "rows": batch_count})



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


print("\nResumo Bronze -> Silver:")
for r in results:
    print(r)

if all(r["status"].startswith("skipped") for r in results):
    print(
        f"\n[DICA] Nenhuma tabela teve dados na partição {execution_date}. "
        "Verifique com `SELECT DISTINCT _ingestion_date FROM bronze.orders` qual data está carregada na Bronze."
    )

notebookutils.notebook.exit(json.dumps({"execution_date": execution_date, "tables": results}))


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
