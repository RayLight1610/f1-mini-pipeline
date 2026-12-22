# Bronze layer – Spark Declarative Pipeline "f1_sdp"
# Spec: docs/ASSIGNMENT.md section 14.3 (P1–P4)
# Streaming tables loaded with Auto Loader; reference files as materialized views.
from pyspark import pipelines as dp   # older docs: import dlt
from pyspark.sql import functions as F

# TODO: implemented step by step (plan → generate → explain back → run → check → commit)
