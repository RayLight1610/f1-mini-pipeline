# Databricks notebook source
# MAGIC %md
# MAGIC # 02 – Silver transform
# MAGIC Types, cleaning, validation, quarantine with dq_reason, de-dup by record_version, explode penalties.
# MAGIC
# MAGIC Spec: `docs/ASSIGNMENT.md` section 4.2. Decisions: `docs/decisions.md`.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql import Window

dbutils.widgets.text("catalog", "workspace")
CATALOG = dbutils.widgets.get("catalog")
LANDING = f"/Volumes/{CATALOG}/f1_raw/landing"

# COMMAND ----------

# TODO: implemented step by step (plan → generate → explain back → run → check → commit)
