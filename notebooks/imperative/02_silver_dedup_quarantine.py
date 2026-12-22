# Databricks notebook source
# MAGIC %md
# MAGIC # Imperative 02 – Silver de-dup + quarantine (learning baseline)
# MAGIC Goal: do by hand what SDP expectations and AUTO CDC do for you – split valid/invalid rows with `dq_reason`, keep the latest `record_version` per key with a window.
# MAGIC
# MAGIC Reads `f1_lab.bronze_results`, writes `f1_lab.silver_results` and `f1_lab.silver_results_quarantine`.
# MAGIC Spec: `docs/ASSIGNMENT.md` section 14.2 (L6–L8).

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql import Window

dbutils.widgets.text("catalog", "workspace")
CATALOG = dbutils.widgets.get("catalog")
LAB = f"{CATALOG}.f1_lab"

# COMMAND ----------

# TODO (L6): types + key normalisation (S4–S8)
# TODO (L7): quarantine with dq_reason (S9)
# TODO (L8): de-dup with row_number() over (race_id, driver_id) by record_version desc, _ingested_at desc (S10)
