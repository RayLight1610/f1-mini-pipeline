# F1 Mini Pipeline – Assignment

**Project:** `f1-mini-pipeline` · **Platform:** Databricks Free Edition (serverless, Unity Catalog) · **Languages:** PySpark + SQL · **Architecture:** Medallion (Bronze → Silver → Gold)

> **About the data:** drivers, teams, circuits and the race calendar are the **real 2026 Formula 1 season** (first five rounds). **Race results, lap times, penalties and pit stops are synthetic** – generated for practice, not the real outcomes.

---

## 1. Context and goal

The analytics team at **PitWall Analytics** (fictional) receives two files from a data vendor after every race: **race results** (JSON) and **pit stops** (CSV). The vendor is unreliable: duplicate records, missing and broken values, corrections sent weeks later, and a format change in the middle of the season.

**Your task** is to build a pipeline that:

1. picks up new files from a landing zone in a Unity Catalog volume;
2. loads them **unchanged** into Bronze;
3. cleans, validates and de-duplicates them into Silver – bad rows are **not lost**, they go to a quarantine table with a reason;
4. builds business tables in Gold (championship standings, race summaries, analytics);
5. runs **incrementally** – each new round is processed by a Lakeflow Job without manual steps;
6. lives in **Git** (GitHub) with a README and a decision log.

**Learning goal:** feel the stages and the movement of data, meet real data problems, practise most core PySpark concepts, and end up with a **reusable template** for the next projects (OddStream, PitWall Wingman, SQL Server ingestion).

---

## 2. Architecture

```
 Your laptop                        Unity Catalog: <catalog>  (default: workspace)
 ───────────                        ────────────────────────────────────────────────────────────
 data/landing_batches/round_NN      Volume  f1_raw.landing
        │  manual upload ────────▶    ├─ results/      (JSON, one file per round)
        │                             ├─ pit_stops/    (CSV,  one file per round)
 data/reference ────────────────▶     └─ reference/    (drivers.json, constructors.csv, races.csv)
                                             │
                      01_bronze_ingest       │  Auto Loader (availableNow) + metadata columns
                                             ▼
                                    Schema f1_bronze   bronze_results, bronze_pit_stops,
                                                       bronze_drivers, bronze_constructors, bronze_races
                                             │
                      02_silver_transform    │  types, cleaning, validation, quarantine, de-dup, explode
                                             ▼
                                    Schema f1_silver   silver_* tables + *_quarantine tables
                                             │
                      03_gold_marts          │  aggregates, window functions, pivots
                                             ▼
                                    Schema f1_gold     standings, race summary, analytics, run log

 Lakeflow Job "f1_mini_pipeline":  bronze ──▶ silver ──▶ gold ──▶ checks
```

**SQL Server analogy:** the landing volume is the folder you `BULK INSERT` from; Bronze is a staging table where everything is `NVARCHAR` exactly as received; Silver is normalised tables with types, constraints and a reject table; Gold is reporting tables / indexed views; the Lakeflow Job is a SQL Agent job with ordered steps.

---

## 3. Source data

### 3.1 Files in the package

| Folder | File | Format | Content |
|---|---|---|---|
| `data/reference/` | `drivers.json` | JSON lines | 22 drivers of the 2026 grid (+ issues) |
| | `constructors.csv` | CSV + header | 11 teams |
| | `races.csv` | CSV + header | rounds 1–5 of the 2026 calendar |
| `data/landing_batches/round_01..05/results/` | `results_rNN.json` | JSON lines | race results of the round |
| `data/landing_batches/round_01..05/pit_stops/` | `pit_stops_rNN.csv` | CSV + header | pit stops of the round |

### 3.2 Data dictionary – `results_rNN.json`

| Field | Meaning | Notes |
|---|---|---|
| `race_id` | race ID (R01..R05) | key |
| `round` | round number | |
| `driver_id` | 3-letter driver code (NOR, VER, …) | key, FK → drivers |
| `constructor_id` | team code (MCL, FER, …) | FK → constructors |
| `grid` | starting position | 1 = pole position |
| `position` | finishing position **as text** | `"DNF"` = did not finish |
| `points` | championship points | top 10: 25-18-15-12-10-8-6-4-2-1 |
| `laps` | laps completed | |
| `status` | Finished, +1 Lap, Retired, … | |
| `fastest_lap_time` | driver's fastest lap | **format changes** during the season |
| `record_version` | version of the record | a correction has a higher version |
| `penalties` | optional **array of objects** `{type, seconds, reason}` | nested JSON |

`pit_stops_rNN.csv`: `race_id, driver_id, stop, lap, duration_sec`

### 3.3 Data quality issues

The files contain **at least 14 deliberately injected problems** from these categories. Finding them is part of the job – **profile before you clean**:

- exact duplicate rows;
- missing keys;
- IDs not present in the reference data (orphans – e.g. a driver who is not on the 2026 grid);
- dirty keys (wrong case, leading spaces);
- text where a number is expected;
- invalid values (negative numbers);
- dirty text (lower case, trailing spaces);
- a **broken JSON line** (truncated);
- **schema drift** – from one round on, a new field appears and the lap-time format changes;
- a **late correction** – the file of one round contains corrected records for an **earlier** round (a post-race penalty changes the podium);
- reference data issues (duplicate, missing value, padded text).

---

## 4. Requirements by layer

### 4.0 Setup – notebook `00_setup` (provided)

Creates schemas `f1_raw`, `f1_bronze`, `f1_silver`, `f1_gold` and the volume `f1_raw.landing` with folders `results/`, `pit_stops/`, `reference/`, `_checkpoints/`. The catalog is a widget parameter.

### 4.1 Bronze – notebook `01_bronze_ingest`

**Principle:** Bronze keeps the **truth as received**. No filters, no fixes, no business logic.

| # | Requirement |
|---|---|
| B1 | `bronze_results` and `bronze_pit_stops` are loaded with **Auto Loader** (`cloudFiles`) using `trigger(availableNow=True)`, with `schemaLocation` and `checkpointLocation` under `_checkpoints/` in the volume. |
| B2 | Every bronze table has metadata columns `_source_file` (from `_metadata.file_path`) and `_ingested_at` (`current_timestamp()`). |
| B3 | Columns stay as strings (Auto Loader's default inference for JSON/CSV); unexpected values land in `_rescued_data`. For results add `.option("cloudFiles.schemaHints", "penalties STRING")` so the nested array is kept as **raw JSON text** in Bronze (it is parsed in Silver, S11). |
| B4 | **Idempotency:** a second run with no new files adds **zero** rows. Prove it and write down the result. |
| B5 | Reference files (`drivers`, `constructors`, `races`) are loaded with a plain batch read in `overwrite` mode. |
| B6 | Log row counts per table (see 4.4). |

**Schema drift note:** when a file with a new field arrives, Auto Loader by default **stops the stream with an error** and updates the stored schema; the next run continues. This is expected behaviour – in the Job you handle it with a **task retry**. Write down what you observed.

### 4.2 Silver – notebook `02_silver_transform`

**Principle:** proper types, clean values, one row per business key. Bad rows are **never silently deleted** – they go to quarantine with a reason.

**Reference tables**

| # | Table | Requirement |
|---|---|---|
| S1 | `silver_drivers` | one row per `driver_id` |
| S2 | `silver_constructors` | `name` trimmed |
| S3 | `silver_races` | `round` and `scheduled_laps` as INT, `race_date` as DATE |

**`silver_results`** – apply the rules **in this order**:

| # | Rule | Details |
|---|---|---|
| S4 | Normalise keys | `driver_id` → UPPER(TRIM()) |
| S5 | Types | `grid`, `laps`, `round`, `record_version` → INT; `points` → DOUBLE; use **try_cast** |
| S6 | Position | `position` → INT (`try_cast`); new column `is_classified` = position is a number |
| S7 | Status | `status` → UPPER(TRIM()) |
| S8 | Fastest lap | new column `fastest_lap_ms` (INT): `"M:SS.mmm"` → minutes·60000 + seconds·1000; `"SS.mmm"` → seconds·1000; NULL stays NULL |
| S9 | Quarantine | a row goes to `silver_results_quarantine` with column `dq_reason` = the **first** rule it breaks, in this order: `missing_race_id` · `missing_driver_id` · `unknown_driver` (not in `silver_drivers`) · `invalid_points` (had a value that is not a number) · `negative_laps` · `negative_grid` |
| S10 | De-duplicate | among valid rows keep **one row per (`race_id`, `driver_id`)**: highest `record_version`, then latest `_ingested_at`. Hint: `row_number()` over a window. |
| S11 | Penalties | `silver_penalties`: parse `penalties` with `from_json` (schema `ARRAY<STRUCT<type STRING, seconds INT, reason STRING>>`) and `explode` it to **one row per penalty**: `race_id, driver_id, penalty_type, seconds, reason` – built from the **de-duplicated** results |
| S12 | Write | `overwrite` of the full table (fine for this mini project; bonus → MERGE) |

**`silver_pit_stops`**

| # | Rule |
|---|---|
| S13 | `duration_sec` → DOUBLE: strip a trailing `"s"`; `"M:SS.mmm"` → seconds; `stop`, `lap` → INT |
| S14 | Quarantine (`silver_pit_stops_quarantine`): missing duration, duration ≤ 0, or unknown driver |
| S15 | De-duplicate on (`race_id`, `driver_id`, `stop`) |
| S16 | New column `is_slow_stop` = `duration_sec >= 60` (not an error – a real event, e.g. a long repair) |

### 4.3 Gold – notebook `03_gold_marts`

**Mandatory**

| # | Table | Content | Technique |
|---|---|---|---|
| G1 | `gold_driver_standings` | **one row per driver per round** (22 × 5 = 110): `round, race_id, driver_id, full_name, constructor_name, race_points` (0 if no valid result), `cumulative_points`, `championship_position` | `crossJoin` drivers × races, `sum() over (partition by driver order by round)`, `rank()` |
| G2 | `gold_constructor_standings` | per round: `round, constructor_id, name, cumulative_points, championship_position` (11 × 5 = 55) | same as G1 at team level |
| G3 | `gold_race_summary` | per race: `race_id, race_name, winner_driver_id, pole_driver_id, fastest_lap_driver_id, dnf_count, penalty_count` | conditional aggregation, `min_by()`, left join |

**Choose at least two**

- **G4 `gold_positions_gained`** – positions gained/lost per driver (grid − position), per race and season total. Who is the overtaking master?
- **G5 `gold_pit_stop_efficiency`** – average and median stop time per team, excluding `is_slow_stop`. Which team has the fastest pit crew?
- **G6 `gold_teammate_battle`** – head-to-head between team-mates: who finished ahead more often (self-join).
- **G7 `gold_points_matrix`** – drivers as rows, rounds as columns, points in the cells (`pivot`) – the classic championship table.
- **G8 `gold_consistency`** – standard deviation of finishing position per driver. Who is the most consistent?

### 4.4 Observability

| # | Requirement |
|---|---|
| O1 | Table `f1_gold.pipeline_run_log`: `run_ts, layer, table_name, rows_in, rows_out, rows_quarantined`. Every notebook appends one row per table it writes. |
| O2 | The last Job task runs `99_acceptance_checks` (provided) and fails the run if the numbers in section 8 are not met. |

---

## 5. Orchestration – Lakeflow Job

| # | Requirement |
|---|---|
| J1 | Job `f1_mini_pipeline` with 4 tasks: `bronze` → `silver` → `gold` → `checks` with **dependencies**. |
| J2 | Job parameter `catalog` (default `workspace`) passed to the notebooks as a widget. |
| J3 | `bronze` task has **retries = 1** (schema drift, see 4.1). |
| J4 | Run manually (**Run now**) after each new round is uploaded. Bonus: a **file arrival trigger** on `landing/results/`, if available in Free Edition. |
| J5 | Tasks run the notebooks from the **Git folder** (section 6), not from a copy. |
| J6 | The `checks` task is expected to fail until round 5 is processed – note in `decisions.md` how you would make checks round-aware (bonus). |

---

## 6. Git and GitHub

**Repository layout**

```
f1-mini-pipeline/
├── README.md                    # what it is, architecture, how to run
├── docs/
│   ├── ASSIGNMENT.md            # this document
│   └── decisions.md             # your decisions (ADRs) + problem log
├── notebooks/
│   ├── 00_setup.py
│   ├── 01_bronze_ingest.py
│   ├── 02_silver_transform.py
│   ├── 03_gold_marts.py
│   └── 99_acceptance_checks.py
├── src/f1/transforms.py         # BONUS: pure functions (parse_lap_ms, normalise_key, ...)
├── tests/test_transforms.py     # BONUS: pytest + assertDataFrameEqual
├── data/sample/                 # the small synthetic files (fine to commit)
└── .gitignore
```

**Steps**

1. GitHub: create an **empty** repo `f1-mini-pipeline`.
2. GitHub: create a **fine-grained Personal Access Token** limited to this repo (Contents: read/write).
3. Databricks: **Settings → Linked accounts → Git integration → GitHub**, paste the token. The token **never** goes into code or a notebook.
4. Databricks: **Workspace → Create → Git folder**, paste the repo URL.
5. Work inside the Git folder: create branch `feature/bronze`, commit with clear messages (`feat: bronze ingestion with Auto Loader`), push, open a pull request in GitHub, merge to `main`.
6. One commit per finished step – not one big commit at the end.

**SQL Server analogy:** an SSDT project in GitLab – feature branch, commit, merge request, review.

---

## 7. Practice map – PySpark concepts covered

| Concept | Where you practise it |
|---|---|
| SparkSession, notebooks, widgets | all notebooks, J2 |
| Reading JSON / CSV, schemas (DDL string, StructType) | B5, profiling |
| Auto Loader, checkpoints, schema evolution, `_rescued_data` | B1–B4, round 4 |
| File metadata (`_metadata`) | B2 |
| `select`, `withColumn`, `alias`, `drop` | S4–S8 |
| `try_cast`, `trim`, `upper`, `regexp_replace`, `split` | S4–S8, S13 |
| `when / otherwise` (CASE) | S6, S9, S16 |
| `filter`, null handling | S9, S14 |
| Anti-join / `isin` for orphans | S9 (`unknown_driver`), S14 |
| `dropDuplicates` vs `row_number()` window | S10, S15 |
| Nested JSON: `from_json`, `explode`, struct fields | S11 |
| `groupBy().agg()`, `sum`, `count`, `avg`, `percentile` | G3, G5 |
| Window functions: running total, `rank`, `row_number` | G1, G2, S10 |
| `crossJoin`, left join, self-join, `broadcast` | G1, G3, G6 |
| `pivot` | G7 |
| `min_by` / `max_by` | G3 |
| Temp views + Spark SQL (do at least one Gold table in SQL **and** PySpark) | G3 |
| Lazy evaluation, `explain()`, shuffles in the plan / Query Profile | G1 (look for `Exchange`) |
| Delta: `saveAsTable`, `DESCRIBE HISTORY`, time travel | after each run |
| Jobs, task dependencies, retries | J1–J4 |
| Git folders, branches, PRs | section 6 |

---

## 8. Work plan – small sessions (30–45 min each)

The project is designed to be done **in small pieces between other trainings**. Every session ends with something that works and one commit.

| # | Session | Done when |
|---|---|---|
| 1 | Run `00_setup`, upload `reference/` + **round_01** only; create the GitHub repo and Git folder | files visible in the volume, repo linked |
| 2 | **Profile** round_01 in a scratch notebook: `display`, `printSchema`, null counts, duplicates. List the issues you find | list of issues in `decisions.md` |
| 3 | Bronze: reference tables (batch) | 3 bronze tables, first commit |
| 4 | Bronze: Auto Loader for results + metadata columns; prove idempotency (run twice) | counts unchanged on 2nd run |
| 5 | Bronze: Auto Loader for pit stops; run log table | bronze done, commit |
| 6 | Silver: reference tables + S4–S8 (types, cleaning) – `display` after every step | clean columns |
| 7 | Silver: S9 quarantine with `dq_reason` | quarantine table |
| 8 | Silver: S10 de-dup with window + S11 penalties (`from_json` + `explode`) | silver results done, commit |
| 9 | Silver: pit stops S13–S16 | silver done, commit |
| 10 | Gold: G1 driver standings (cross join + running total + rank) | 110 rows |
| 11 | Gold: G2 + G3 (do G3 once in SQL, once in PySpark) | commit |
| 12 | Lakeflow Job (J1–J5); upload **round_02**, run | job green up to gold |
| 13 | Upload round_03, run; then round_04 (**schema drift!**), run; observe the retry | notes in `decisions.md` |
| 14 | Upload round_05 (**late correction!**), run; `99_acceptance_checks` green | all checks pass |
| 15 | Two optional Gold tables, README, final PR | Definition of Done |

**Method reminders:** write "I expect…" before running a cell · comment skeleton first (T-SQL → PySpark) · cheat sheet, Claude Code and Genie are fine – ask *which function and why*, then write it yourself · every failure goes into `decisions.md` (what happened, why, how you fixed it) – that is interview material.

---

## 9. Acceptance numbers (after all 5 rounds)

| Check | Expected |
|---|---|
| `silver_drivers` | 22 rows |
| `silver_constructors`, team WIL | name = `Williams` (trimmed) |
| `silver_results` | **106** rows; per race R01=22, R02=20, R03=21, R04=21, R05=22 |
| duplicates on (race_id, driver_id) in `silver_results` | 0 |
| `silver_results_quarantine` | **6** rows, one per `dq_reason`* |
| `fastest_lap_ms` IS NULL in `silver_results` | 1 (R04, BOR) |
| R02 winner after the correction | SAI |
| `silver_penalties` | **13** rows, 70 penalty seconds in total |
| `silver_pit_stops` | **147** rows, 1 with `is_slow_stop` |
| `silver_pit_stops_quarantine` | 10 rows |
| `gold_driver_standings` | 110 rows; after round 5: 1. LEC 52, 2. COL 43, 3. BEA 41 |
| `gold_constructor_standings` | 55 rows; after round 5: 1. ALP 76, 2. FER 74, 3. AUD 65 |
| `gold_race_summary` R01 | winner LEC, pole HAD, fastest lap GAS |
| `gold_race_summary` R04 | winner COL, fastest lap HUL |

\* The truncated JSON line: if your Bronze does not produce a row for it, quarantine will have **5** rows. Find out what Auto Loader did with that line (`_rescued_data`? an all-NULL row? nothing?) and **write it down** in `decisions.md`.

Remember: the results are synthetic – a surprising championship order is expected.

---

## 10. Definition of Done

- [ ] 4 notebooks + checks, parameterised with widgets
- [ ] Bronze is idempotent (proven by a re-run)
- [ ] Quarantine tables with `dq_reason`; nothing lost silently: bronze = silver + quarantine + removed duplicates/old versions
- [ ] 3 mandatory + at least 2 optional Gold tables
- [ ] `pipeline_run_log` is populated
- [ ] Lakeflow Job with 4 dependent tasks, run for all 5 rounds
- [ ] `99_acceptance_checks` is green
- [ ] GitHub: README, `decisions.md`, at least 5 meaningful commits, at least 1 PR
- [ ] Blank page: draw the architecture and the data flow from memory

---

## 11. Bonus tasks

1. **MERGE instead of overwrite** in Silver (`MERGE INTO … WHEN MATCHED AND s.record_version > t.record_version THEN UPDATE …`). SQL Server analogy: an idempotent `MERGE`.
2. **Lakeflow Spark Declarative Pipelines** version of Bronze + Silver: streaming tables + expectations (`DROP ROW`) instead of hand-made quarantine. Compare both approaches in `decisions.md`.
3. **Unit tests** for `parse_lap_ms` and the quarantine rule with pytest.
4. **UDF vs built-ins:** write `parse_lap_ms` as a Python UDF, then with built-in functions; compare `explain()` and timing.
5. **Liquid clustering** on `silver_results` by `race_id`.
6. **AI/BI Dashboard or Genie space** on the Gold tables: "Who led the championship after round 3?"
7. **Round-aware checks** (J6): the checks notebook reads the max processed round and validates only what is expected so far.

---

## 12. How realistic is this?

**Realistic:** landing → bronze → silver → gold, Auto Loader with checkpoints, schema drift, late-arriving corrections, quarantine tables, de-dup by version, job orchestration, Git workflow – these are exactly the patterns of real Databricks projects.

**Simplified:** tiny data volumes (no performance tuning needed), manual uploads instead of a real source (cloud storage, API, SQL Server via Lakeflow Connect/JDBC), `overwrite` instead of incremental MERGE in Silver, one environment instead of dev/test/prod with Asset Bundles, no data contracts or alerting.

**Next steps towards production** (later projects): real sources (SQL Server CDC, APIs), MERGE/SCD2, Declarative Pipelines with expectations, Asset Bundles + CI/CD, monitoring and alerts.

---

## 13. Cheat sheet for this project

| Task | PySpark | SQL |
|---|---|---|
| Auto Loader | `spark.readStream.format("cloudFiles").option("cloudFiles.format","json").option("cloudFiles.schemaLocation", p).load(path)` | `STREAM read_files(...)` |
| Write stream once | `.writeStream.option("checkpointLocation", c).trigger(availableNow=True).toTable(t)` | |
| File path | `F.col("_metadata.file_path")` | `_metadata.file_path` |
| Safe cast | `F.col("x").try_cast("int")` | `try_cast(x AS INT)` |
| Split text | `F.split("t", ":").getItem(0)` | `split(t, ':')[0]` |
| Strip suffix | `F.regexp_replace("d", "s$", "")` | `regexp_replace(d, 's$', '')` |
| Parse JSON text | `F.from_json("penalties", "ARRAY<STRUCT<type STRING, seconds INT, reason STRING>>")` | `from_json(penalties, '...')` |
| One row per array item | `F.explode("arr")` | `LATERAL VIEW explode(arr)` / `explode()` |
| Row number | `F.row_number().over(Window.partitionBy(...).orderBy(F.desc(...)))` | `ROW_NUMBER() OVER (...)` |
| Running total | `F.sum("p").over(Window.partitionBy("driver_id").orderBy("round"))` | `SUM(p) OVER (PARTITION BY ... ORDER BY ...)` |
| Rank | `F.rank().over(Window.partitionBy("round").orderBy(F.desc("cum")))` | `RANK() OVER (...)` |
| Value at minimum | `F.min_by("driver_id", "fastest_lap_ms")` | `min_by(driver_id, fastest_lap_ms)` |
| Orphans | `df.join(ref, "driver_id", "left_anti")` | `WHERE NOT EXISTS (...)` |
| Pivot | `df.groupBy("driver_id").pivot("round").sum("points")` | `PIVOT (...)` |
| Cross join | `drivers.crossJoin(races)` | `CROSS JOIN` |
| Append to table | `df.write.mode("append").saveAsTable(t)` | `INSERT INTO` |
