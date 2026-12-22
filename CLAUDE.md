# CLAUDE.md – f1-mini-pipeline

## Project
Medallion pipeline (Bronze → Silver → Gold) on Databricks Free Edition for F1 race data, built in two parts:
1. **Imperative learning baseline** – `notebooks/imperative/`, writes only to schema `f1_lab`.
2. **Production version as a Spark Declarative Pipeline** – `pipelines/f1_sdp/`, owns schemas `f1_bronze`, `f1_silver`, `f1_gold`.

The specification is `docs/ASSIGNMENT.md`. **Section 14 is the current plan** and overrides earlier sections where they differ. If a request conflicts with the spec, stop and ask.

## How we work (AI-first, human-validated)
1. Before writing code, propose a short **plan** (which file, which tables, which requirement IDs such as L1 or P8) and wait for approval.
2. Work in **small steps**: one requirement or one table at a time. No large rewrites.
3. After each step, **explain every non-trivial line** in plain words and give the SQL Server / T-SQL equivalent where one exists. The owner is a senior SQL Server developer learning PySpark and Databricks.
4. For SDP code, also explain **what the pipeline does for us** that the imperative version does by hand (checkpoints, ordering, retries, de-dup).
5. Never claim something works without running it or saying how to verify it.
6. Every assumption or design choice goes into `docs/decisions.md` as a short ADR (context, decision, alternatives, consequences).

## Code conventions
- PySpark: `from pyspark.sql import functions as F`, `from pyspark.sql import Window`.
- SDP Python API: `from pyspark import pipelines as dp`. Gold layer in SQL (`gold.sql`).
- Prefer `F.col("x")`; built-in functions over Python UDFs; `try_cast` for unsafe casts.
- Never silently drop rows – invalid rows go to a `*_quarantine` table with `dq_reason`.
- Notebooks use a `catalog` widget; no hard-coded catalog names. SDP tables use fully qualified names (`f1_bronze.x`, `f1_silver.x`, `f1_gold.x`) under the pipeline's default catalog.
- Table names, columns and rules exactly as in `docs/ASSIGNMENT.md` (sections 4, 9 and 14).
- The two versions **never write to the same tables**.

## Layout
- `notebooks/00_setup.py` – schemas, landing volume, folders
- `notebooks/imperative/` – learning baseline (L1–L8)
- `pipelines/f1_sdp/` – bronze.py, silver.py, gold.sql (P1–P12)
- `notebooks/99_acceptance_checks.py` – runs against the SDP tables
- `docs/` – ASSIGNMENT.md, decisions.md · `data/sample/` – small synthetic files

## Validation (definition of correct)
- `99_acceptance_checks` must pass after all 5 rounds – do **not** edit the expected numbers to make it pass.
- Imperative Bronze must be idempotent: a re-run without new files adds zero rows.
- SDP expectations on the valid flow should drop 0 rows (bad rows are already in quarantine).
- Reconciliation: bronze rows = silver rows + quarantine rows + removed duplicates/old versions.

## Never
- Never write tokens, passwords or keys into code, notebooks or this repo.
- Never use real employer code, schemas or data.
- Never `collect()` or `toPandas()` a full table.
- Never run destructive commands (`DROP`, `rm -rf`, deleting checkpoints, full refresh of the pipeline) without asking first.
- Never commit or push without being asked.
