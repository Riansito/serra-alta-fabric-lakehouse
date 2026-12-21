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
# META     }
# META   }
# META }

# PARAMETERS CELL ********************

# Fabric Notebook: nb_01_raw_to_bronze
# Objetivo: Ler os arquivos Parquet da camada Raw (Files/raw/postgres/<tabela>/ano=.../mes=.../dia=...)
# referentes à data de execução, adicionar metadados técnicos de linhagem e gravar
# nas tabelas Delta do schema `bronze`, particionadas por `_ingestion_date` e idempotentes via `replaceWhere`.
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
from pyspark.sql import functions as F
from pyspark.sql.utils import AnalysisException

# Resolve data de execução no fuso de Brasília (-03:00) se não informada
if not execution_date or not execution_date.strip():
    br_tz = timezone(timedelta(hours=-3))
    execution_date = datetime.now(br_tz).strftime("%Y-%m-%d")

year, month, day = execution_date.split("-")
print(f"Processando lote Raw -> Bronze para execution_date = {execution_date}")

# Lista das tabelas de origem (ou lê dinamicamente de meta.watermark_control se existir)
if spark.catalog.tableExists("meta.watermark_control"):
    tables = [
        row["table_name"]
        for row in spark.table("meta.watermark_control").select("table_name").orderBy("table_name").collect()
    ]
else:
    tables = [
        "customers",
        "farms",
        "order_items",
        "orders",
        "payments",
        "products",
        "stores",
        "subscription_plans",
        "subscriptions",
    ]

print(f"Tabelas configuradas ({len(tables)}): {tables}")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


# %%
# Garante que o schema bronze exista no data_lakehouse
spark.sql("CREATE SCHEMA IF NOT EXISTS bronze")

results = []

for table_name in tables:
    raw_path = f"Files/raw/postgres/{table_name}/ano={year}/mes={month}/dia={day}"
    target_table = f"bronze.{table_name}"

    try:
        df_raw = spark.read.parquet(raw_path)
    except AnalysisException as err:
        msg = str(err)
        if "PATH_NOT_FOUND" in msg or "Path does not exist" in msg:
            print(f"[SKIP] Pasta não encontrada para {table_name} em {raw_path}")
            results.append({"table": target_table, "status": "skipped_no_files", "rows": 0})
            continue
        raise

    if df_raw.isEmpty():
        print(f"[SKIP] Arquivo vazio para {table_name} em {raw_path}")
        results.append({"table": target_table, "status": "skipped_empty", "rows": 0})
        continue

    row_count = df_raw.count()

    # Adiciona apenas metadados técnicos (sem transformar regras de negócio na Bronze)
    df_bronze = (
        df_raw
        .withColumn("_ingestion_date", F.to_date(F.lit(execution_date)))
        .withColumn("_ingestion_ts", F.current_timestamp())
        .withColumn("_source_system", F.lit("neon_postgres"))
        .withColumn("_source_file", F.input_file_name())
    )

    if not spark.catalog.tableExists(target_table):
        (
            df_bronze.write
            .format("delta")
            .mode("overwrite")
            .partitionBy("_ingestion_date")
            .saveAsTable(target_table)
        )
        action = "created"
    else:
        # Idempotência: substitui somente a partição da data processada
        (
            df_bronze.write
            .format("delta")
            .mode("overwrite")
            .option("replaceWhere", f"_ingestion_date = DATE '{execution_date}'")
            .option("mergeSchema", "true")
            .saveAsTable(target_table)
        )
        action = "replaced_partition"

    print(f"[OK] {target_table}: {row_count} linha(s) gravada(s) ({action}) na partição {execution_date}")
    results.append({"table": target_table, "status": action, "rows": row_count})


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# %%
print("\nResumo Raw -> Bronze:")
for r in results:
    print(r)

notebookutils.notebook.exit(json.dumps({"execution_date": execution_date, "tables": results}))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
