# F1 Mini Pipeline

An incremental **medallion pipeline (Bronze → Silver → Gold)** on Databricks for Formula 1 race data, built as a **Spark Declarative Pipeline**, orchestrated by a **Lakeflow Job** and versioned in Git. A small **imperative baseline** (Auto Loader + Structured Streaming by hand) is kept alongside it to compare the two approaches.

A fictional analytics team, *PitWall Analytics*, receives two files from an unreliable data vendor after every race: race results (JSON) and pit stops (CSV). The pipeline ingests them incrementally, cleans and validates them without losing bad rows, and builds championship standings and race analytics.

> Drivers, teams, circuits and calendar are the real 2026 season (rounds 1–5). Results, lap times, penalties and pit stops are **synthetic**.

## Architecture

```
 Landing volume (UC)          Bronze               Silver                    Gold
 ───────────────────          ──────               ──────                    ────
 results/*.json   ─┐  streaming tables     view + quarantine        materialized views
 pit_stops/*.csv  ─┼─ (Auto Loader) ─▶ raw, unchanged ─▶ AUTO CDC (SCD1) ─▶ driver / constructor standings
 reference/*      ─┘                   + metadata        expectations         race summary, analytics

 Spark Declarative Pipeline "f1_sdp"   (pipelines/f1_sdp: bronze.py · silver.py · gold.sql)
 Lakeflow Job "f1_mini_pipeline":  sdp pipeline task ──▶ acceptance checks
```

## Data problems the pipeline handles

- duplicate records and late corrections (`record_version`)
- broken values (`"abc"` points, negative laps, `-1` grid, `"2:01.500"` durations)
- orphan keys and dirty keys (`" lin"`)
- a truncated JSON line
- **schema drift** in round 4 (new column, changed lap-time format)
- nested penalties array (`from_json` + `explode`)

Bad rows are never dropped silently: they go to `*_quarantine` tables with a `dq_reason`.

## Repository

| Path | Purpose |
|---|---|
| `notebooks/00_setup.py` | schemas, landing volume, folders |
| `pipelines/f1_sdp/bronze.py` | streaming tables with Auto Loader, reference tables |
| `pipelines/f1_sdp/silver.py` | typing, quarantine, AUTO CDC de-dup, expectations |
| `pipelines/f1_sdp/gold.sql` | business tables as materialized views |
| `notebooks/imperative/` | learning baseline: Auto Loader, checkpoints, manual de-dup and quarantine |
| `notebooks/99_acceptance_checks.py` | expected numbers after all 5 rounds |
| `docs/ASSIGNMENT.md` | full specification |
| `docs/decisions.md` | design decisions (ADRs) and problem log |
| `data/sample/` | small synthetic input files |
| `CLAUDE.md` | rules for the AI coding assistant |

## How to run

1. Link this repo as a **Git folder** in Databricks.
2. Run `00_setup` once.
3. Upload `data/sample/reference/*` and round 1 files to the landing volume.
4. Create the pipeline `f1_sdp` from `pipelines/f1_sdp/` and the Lakeflow Job (pipeline task → checks).
5. Run the Job. Upload the next round and run again.
6. After round 5, `99_acceptance_checks` should pass.

## How this project is built

AI-assisted, human-designed. I define the architecture, the rules and the expected results; an AI assistant generates code in small steps; I review and explain every step, run it and verify it against the acceptance checks. Decisions and problems are logged in `docs/decisions.md`.

## Status

- [x] Setup and Git folder
- [ ] Imperative baseline: Bronze + Silver step
- [ ] SDP Bronze
- [ ] SDP Silver
- [ ] SDP Gold
- [ ] Lakeflow Job
- [ ] All 5 rounds processed, acceptance checks green
