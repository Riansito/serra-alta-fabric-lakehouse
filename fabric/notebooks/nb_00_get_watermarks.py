# Fabric Notebook: nb_00_get_watermarks
# Objetivo: Garantir que a tabela de controle meta.watermark_control exista
# no Lakehouse (data_lakehouse) e retornar a lista de tabelas + último watermark
# para o Data Pipeline pl_ingest_postgres_raw.

# %%
import json
from pyspark.sql import functions as F

DEFAULT_WATERMARK = "1900-01-01 00:00:00.000000"

SOURCE_TABLES = [
    ("farms", "updated_at"),
    ("products", "updated_at"),
    ("stores", "updated_at"),
    ("customers", "updated_at"),
    ("subscription_plans", "updated_at"),
    ("subscriptions", "updated_at"),
    ("orders", "updated_at"),
    ("order_items", "updated_at"),
    ("payments", "updated_at"),
]

# %%
# 1. Cria o schema meta e a tabela Delta de controle, caso ainda não existam
spark.sql("CREATE SCHEMA IF NOT EXISTS meta")

spark.sql("""
    CREATE TABLE IF NOT EXISTS meta.watermark_control (
        table_name     STRING,
        watermark_col  STRING,
        last_watermark STRING,
        updated_at     TIMESTAMP
    )
    USING DELTA
""")

# %%
# 2. Se a tabela estiver vazia (1ª execução) ou faltar alguma tabela nova, insere com watermark inicial
existing_tables = {
    row["table_name"]
    for row in spark.table("meta.watermark_control").select("table_name").collect()
}

missing_rows = [
    (tbl, col, DEFAULT_WATERMARK)
    for tbl, col in SOURCE_TABLES
    if tbl not in existing_tables
]

if missing_rows:
    df_seed = (
        spark.createDataFrame(missing_rows, ["table_name", "watermark_col", "last_watermark"])
        .withColumn("updated_at", F.current_timestamp())
    )
    df_seed.write.mode("append").saveAsTable("meta.watermark_control")
    print(f"Inseridas {len(missing_rows)} tabela(s) em meta.watermark_control.")

# %%
# 3. Lê o estado atual e devolve em JSON para o Data Pipeline consumir no ForEach
df_control = spark.table("meta.watermark_control").orderBy("table_name")
payload = [
    {
        "table_name": row["table_name"],
        "watermark_col": row["watermark_col"],
        "last_watermark": row["last_watermark"],
    }
    for row in df_control.collect()
]

print("Configuração retornada para o pipeline:")
for item in payload:
    print(item)

notebookutils.notebook.exit(json.dumps(payload))
