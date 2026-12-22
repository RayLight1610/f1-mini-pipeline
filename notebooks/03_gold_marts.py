# Databricks notebook source
# MAGIC %md
# MAGIC # 03 – Gold marts
# MAGIC Championship standings, race summaries, analytics, run log.
# MAGIC
# MAGIC Spec: `docs/ASSIGNMENT.md` section 4.3. Decisions: `docs/decisions.md`.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql import Window

dbutils.widgets.text("catalog", "workspace")
CATALOG = dbutils.widgets.get("catalog")
LANDING = f"/Volumes/{CATALOG}/f1_raw/landing"

# COMMAND ----------

# TODO: implemented step by step (plan → generate → explain back → run → check → commit)
