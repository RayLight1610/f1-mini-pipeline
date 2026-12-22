# Databricks notebook source
# MAGIC %md
# MAGIC # 01 – Bronze ingestion
# MAGIC Auto Loader (availableNow) loads landing files unchanged + metadata columns. Reference files as batch.
# MAGIC
# MAGIC Spec: `docs/ASSIGNMENT.md` section 4.1. Decisions: `docs/decisions.md`.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql import Window

dbutils.widgets.text("catalog", "workspace")
CATALOG = dbutils.widgets.get("catalog")
LANDING = f"/Volumes/{CATALOG}/f1_raw/landing"

# COMMAND ----------

# TODO: implemented step by step (plan → generate → explain back → run → check → commit)
