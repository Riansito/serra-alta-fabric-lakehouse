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

# Fabric Notebook: nb_00_update_watermarks
# Objetivo: Atualizar meta.watermark_control após o ForEach copiar as tabelas
# que tiveram dados novos/alterados no Neon PostgreSQL.
#
# IMPORTANTE NO FABRIC:
# Marque a primeira célula de código (updates_json = "[]") como "Parameter cell"
# (clique nos "..." da célula -> Toggle parameter cell).


# [PARAMETER CELL] -> No Fabric, marque esta célula como Parameter cell!
updates_json = "[]"


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


import json
from pyspark.sql import functions as F
from pyspark.sql.window import Window

raw_updates = json.loads(updates_json) if updates_json and updates_json.strip() else []
updates = [json.loads(u) if isinstance(u, str) else u for u in raw_updates]

if not updates:
    print("Nenhuma tabela teve novos dados nesta execução. Watermark mantido.")
    notebookutils.notebook.exit("NO_UPDATES")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************



# Garante 1 linha por table_name (caso haja duplicidade) mantendo o maior new_watermark
rows = [(u["table_name"], u["new_watermark"]) for u in updates]
df_raw_updates = spark.createDataFrame(rows, ["table_name", "new_watermark"])

w = Window.partitionBy("table_name").orderBy(F.col("new_watermark").desc())
df_dedup_updates = (
    df_raw_updates
    .withColumn("rn", F.row_number().over(w))
    .filter(F.col("rn") == 1)
    .drop("rn")
    .withColumn("updated_at", F.current_timestamp())
)

df_dedup_updates.createOrReplaceTempView("vw_watermark_updates")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


# Atualiza a tabela Delta de controle usando MERGE
spark.sql("""
    MERGE INTO meta.watermark_control AS target
    USING vw_watermark_updates AS source
    ON target.table_name = source.table_name
    WHEN MATCHED AND source.new_watermark > target.last_watermark THEN
        UPDATE SET
            target.last_watermark = source.new_watermark,
            target.updated_at     = source.updated_at
""")

print(f"Watermarks atualizados para {df_dedup_updates.count()} tabela(s).")
display(spark.table("meta.watermark_control").orderBy("table_name"))
notebookutils.notebook.exit("UPDATED")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
