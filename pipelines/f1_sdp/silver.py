# Silver layer – Spark Declarative Pipeline "f1_sdp"
# Spec: docs/ASSIGNMENT.md section 14.3 (P5–P10)
# Typed view → quarantine streaming table + AUTO CDC into silver_results; penalties and pit stops.
from pyspark import pipelines as dp   # older docs: import dlt
from pyspark.sql import functions as F
from pyspark.sql import Window

# TODO: implemented step by step
