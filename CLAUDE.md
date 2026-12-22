# CLAUDE.md – f1-mini-pipeline

## Project
Medallion pipeline (Bronze → Silver → Gold) on Databricks Free Edition for F1 race data.
The full specification is `docs/ASSIGNMENT.md` – it is the source of truth. If a request conflicts with it, stop and ask.

## How we work (AI-first, human-validated)
1. Before writing code, propose a short **plan** (which notebook, which cells, which tables) and wait for approval.
2. Work in **small steps**: one notebook section at a time. No large rewrites.
3. After each step, **explain every non-trivial line** in plain words and give the SQL Server / T-SQL equivalent where one exists. The owner is a senior SQL Server developer learning PySpark.
4. Never claim something works without running it or saying how to verify it.
5. Every assumption or design choice goes into `docs/decisions.md` as a short ADR (context, decision, alternatives, consequences).

## Code conventions
- PySpark: `from pyspark.sql import functions as F` and `from pyspark.sql import Window`.
- Prefer `F.col("x")` in chains; built-in functions over Python UDFs.
- Safe casts with `try_cast`; never silently drop rows – invalid rows go to a `*_quarantine` table with `dq_reason`.
- Notebooks are parameterised with widgets (`catalog`); no hard-coded catalog names.
- Table names, columns and rules exactly as in `docs/ASSIGNMENT.md` (sections 4 and 9).
- Every notebook appends row counts to `f1_gold.pipeline_run_log`.

## Layout
- `notebooks/` – 00_setup, 01_bronze_ingest, 02_silver_transform, 03_gold_marts, 99_acceptance_checks
- `src/f1/` – pure, testable functions (bonus) · `tests/` – pytest (bonus)
- `docs/` – ASSIGNMENT.md, decisions.md · `data/sample/` – small synthetic files

## Validation (definition of correct)
- `notebooks/99_acceptance_checks.py` must pass after all 5 rounds – do **not** edit the expected numbers to make it pass.
- Bronze must be idempotent: a re-run without new files adds zero rows.
- Reconciliation: bronze rows = silver rows + quarantine rows + removed duplicates/old versions.

## Never
- Never write tokens, passwords or keys into code, notebooks or this repo.
- Never use real employer code, schemas or data.
- Never `collect()` or `toPandas()` a full table.
- Never run destructive commands (`DROP`, `rm -rf`, deleting checkpoints) without asking first.
- Never commit or push without being asked.
