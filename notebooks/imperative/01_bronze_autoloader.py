# Databricks notebook source
# MAGIC %md
# MAGIC # Imperative 01 – Bronze with Auto Loader (learning baseline)
# MAGIC Goal: see the mechanics that SDP hides – `readStream`/`writeStream`, checkpoint, `availableNow`, idempotency, schema drift.
# MAGIC
# MAGIC Writes only to schema **`f1_lab`** (never to f1_bronze/f1_silver/f1_gold – those belong to the SDP pipeline).
# MAGIC Spec: `docs/ASSIGNMENT.md` section 14.2 (L1–L5).

# COMMAND ----------

from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "workspace")
CATALOG = dbutils.widgets.get("catalog")
LANDING = f"/Volumes/{CATALOG}/f1_raw/landing"
LAB = f"{CATALOG}.f1_lab"
CHECKPOINTS = f"{LANDING}/_checkpoints/lab"

# COMMAND ----------

# TODO (L1–L3): Auto Loader for results → f1_lab.bronze_results
# TODO (L4): run twice, prove zero new rows on the 2nd run
# TODO (L5): upload round 4, observe the schema-drift failure and the successful re-run
