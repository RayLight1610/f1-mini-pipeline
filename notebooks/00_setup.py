# Databricks notebook source
# MAGIC %md
# MAGIC # 00 – Setup: schemas, volume, folders
# MAGIC Run **once**. Creates `f1_raw`, `f1_bronze`, `f1_silver`, `f1_gold` (owned by the SDP pipeline), `f1_lab` (imperative learning notebooks) and the volume `f1_raw.landing` with its folders.
# MAGIC Then upload files in the UI: **Catalog → <catalog> → f1_raw → landing → Upload to this volume**.

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")
CATALOG = dbutils.widgets.get("catalog")

for schema in ["f1_raw", "f1_bronze", "f1_silver", "f1_gold", "f1_lab"]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{schema}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.f1_raw.landing")

BASE = f"/Volumes/{CATALOG}/f1_raw/landing"
for folder in ["results", "pit_stops", "reference", "_checkpoints"]:
    dbutils.fs.mkdirs(f"{BASE}/{folder}")

display(dbutils.fs.ls(BASE))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Where to upload the files
# MAGIC | From the package | To the volume |
# MAGIC |---|---|
# MAGIC | `data/sample/reference/*` | `/Volumes/<catalog>/f1_raw/landing/reference/` |
# MAGIC | `data/sample/landing_batches/round_NN/results/results_rNN.json` | `/Volumes/<catalog>/f1_raw/landing/results/` |
# MAGIC | `data/sample/landing_batches/round_NN/pit_stops/pit_stops_rNN.csv` | `/Volumes/<catalog>/f1_raw/landing/pit_stops/` |
# MAGIC
# MAGIC **Start with reference + round_01 only.** Upload the next rounds one at a time, once the Job exists.
# MAGIC
# MAGIC **Reset** (start from scratch): drop the tables in bronze/silver/gold **and** delete the `_checkpoints` folder – otherwise Auto Loader remembers which files it has already processed.
