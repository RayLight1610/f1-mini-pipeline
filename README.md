# F1 Mini Pipeline

An incremental **medallion pipeline (Bronze → Silver → Gold)** on Databricks for Formula 1 race data, orchestrated by a **Lakeflow Job** and versioned in Git.

A fictional analytics team, *PitWall Analytics*, receives two files from an unreliable data vendor after every race: race results (JSON) and pit stops (CSV). The pipeline ingests them incrementally, cleans and validates them without losing bad rows, and builds championship standings and race analytics.

> Drivers, teams, circuits and calendar are the real 2026 season (rounds 1–5). Results, lap times, penalties and pit stops are **synthetic**.

## Architecture

```
 Landing volume (UC)          Bronze               Silver                    Gold
 ───────────────────          ──────               ──────                    ────
 results/*.json   ─┐                                                         driver standings
 pit_stops/*.csv  ─┼─ Auto Loader ─▶ raw, unchanged ─▶ typed, validated ─▶   constructor standings
 reference/*      ─┘  (availableNow)   + metadata      de-duplicated         race summary
                                                       + quarantine          pit stop analytics

 Lakeflow Job "f1_mini_pipeline":  bronze ──▶ silver ──▶ gold ──▶ checks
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
| `notebooks/01_bronze_ingest.py` | Auto Loader ingestion |
| `notebooks/02_silver_transform.py` | cleaning, validation, quarantine, de-dup |
| `notebooks/03_gold_marts.py` | business tables |
| `notebooks/99_acceptance_checks.py` | expected numbers after all 5 rounds |
| `docs/ASSIGNMENT.md` | full specification |
| `docs/decisions.md` | design decisions (ADRs) and problem log |
| `data/sample/` | small synthetic input files |
| `CLAUDE.md` | rules for the AI coding assistant |

## How to run

1. Link this repo as a **Git folder** in Databricks.
2. Run `00_setup` once.
3. Upload `data/sample/reference/*` and round 1 files to the landing volume.
4. Run the Lakeflow Job. Upload the next round and run again.
5. After round 5, `99_acceptance_checks` should pass.

## How this project is built

AI-assisted, human-designed. I define the architecture, the rules and the expected results; an AI assistant generates code in small steps; I review and explain every step, run it and verify it against the acceptance checks. Decisions and problems are logged in `docs/decisions.md`.

## Status

- [ ] Setup and Git folder
- [ ] Bronze
- [ ] Silver
- [ ] Gold
- [ ] Lakeflow Job
- [ ] All 5 rounds processed, acceptance checks green
