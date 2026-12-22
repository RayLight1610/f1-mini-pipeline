# Databricks notebook source
# MAGIC %md
# MAGIC # 99 – Acceptance checks
# MAGIC Validates your tables against the acceptance numbers in the assignment (section 9).
# MAGIC **Run after all 5 rounds are processed.** A failing check tells you where to look.

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")
CATALOG = dbutils.widgets.get("catalog")
S, G = f"{CATALOG}.f1_silver", f"{CATALOG}.f1_gold"

results, fails = [], []
def check(name, cond, hint=""):
    results.append(("PASS" if cond else "FAIL", name, "" if cond else hint))
    if not cond:
        fails.append(name)

# COMMAND ----------

drv = spark.table(f"{S}.silver_drivers")
check("silver_drivers = 22 rows", drv.count() == 22, "de-duplicate on driver_id (S1)")

con = spark.table(f"{S}.silver_constructors")
wil = con.filter("constructor_id = 'WIL'").first()
check("WIL name trimmed", wil is not None and wil["name"] == "Williams", "trim name (S2)")

res = spark.table(f"{S}.silver_results")
n = res.count()
check("silver_results = 106 rows", n == 106, f"got {n} - check S4 key normalisation, S9 quarantine, S10 de-dup")
per_race = {r["race_id"]: r["count"] for r in res.groupBy("race_id").count().collect()}
check("per race R01=22 R02=20 R03=21 R04=21 R05=22",
      per_race == {"R01": 22, "R02": 20, "R03": 21, "R04": 21, "R05": 22}, str(per_race))
dups = res.groupBy("race_id", "driver_id").count().filter("count > 1").count()
check("0 duplicates on (race_id, driver_id)", dups == 0, f"{dups} duplicates - S10")
nulls = [(r["race_id"], r["driver_id"]) for r in res.filter("fastest_lap_ms IS NULL").collect()]
check("fastest_lap_ms NULL only for (R04, BOR)", nulls == [("R04", "BOR")], f"got {nulls} - both time formats (S8)")
w = [r["driver_id"] for r in res.filter("race_id = 'R02' AND position = 1").collect()]
check("R02 winner = SAI (after the correction)", w == ["SAI"], f"got {w} - record_version in S10")

q = spark.table(f"{S}.silver_results_quarantine")
qc = q.count()
check("results quarantine = 6 (or 5, see assignment)", qc in (5, 6), f"got {qc}")
reasons = {r["dq_reason"] for r in q.select("dq_reason").distinct().collect()}
need = {"missing_driver_id", "unknown_driver", "invalid_points", "negative_laps", "negative_grid"}
check("dq_reason codes from S9", need.issubset(reasons), f"missing: {need - reasons}")

pen = spark.table(f"{S}.silver_penalties")
pen_secs = pen.agg({"seconds": "sum"}).first()[0]
check("silver_penalties = 13 rows, 70 seconds", pen.count() == 13 and pen_secs == 70,
      f"got {pen.count()} rows / {pen_secs} s - from_json + explode on de-duplicated results (S11)")

ps = spark.table(f"{S}.silver_pit_stops")
check("silver_pit_stops = 147 rows", ps.count() == 147, f"got {ps.count()} - S13..S15")
check("is_slow_stop = 1", ps.filter("is_slow_stop").count() == 1, "the M:SS.mmm format (S13)")
psq = spark.table(f"{S}.silver_pit_stops_quarantine")
check("pit stop quarantine = 10 rows", psq.count() == 10, f"got {psq.count()}")

# COMMAND ----------

ds = spark.table(f"{G}.gold_driver_standings")
check("gold_driver_standings = 110 rows", ds.count() == 110, "cross join drivers x races (G1)")
top = [(r["driver_id"], float(r["cumulative_points"])) for r in
       ds.filter("round = 5").orderBy("championship_position", "driver_id").limit(3).collect()]
check("after round 5: LEC 52, COL 43, BEA 41", top == [("LEC", 52.0), ("COL", 43.0), ("BEA", 41.0)], str(top))

cs = spark.table(f"{G}.gold_constructor_standings")
check("gold_constructor_standings = 55 rows", cs.count() == 55, "cross join teams x races (G2)")
ctop = [(r["constructor_id"], float(r["cumulative_points"])) for r in
        cs.filter("round = 5").orderBy("championship_position", "constructor_id").limit(3).collect()]
check("teams after round 5: ALP 76, FER 74, AUD 65", ctop == [("ALP", 76.0), ("FER", 74.0), ("AUD", 65.0)], str(ctop))

rs = {r["race_id"]: r for r in spark.table(f"{G}.gold_race_summary").collect()}
r1 = rs.get("R01")
check("R01: winner LEC, pole HAD, fastest lap GAS",
      r1 is not None and (r1["winner_driver_id"], r1["pole_driver_id"], r1["fastest_lap_driver_id"]) == ("LEC", "HAD", "GAS"),
      str(r1))
r4 = rs.get("R04")
check("R04: winner COL, fastest lap HUL",
      r4 is not None and (r4["winner_driver_id"], r4["fastest_lap_driver_id"]) == ("COL", "HUL"), str(r4))

# COMMAND ----------

for status, name, hint in results:
    print(f"{status}  {name}" + (f"   -> {hint}" if hint else ""))
print(f"\n{len(results) - len(fails)}/{len(results)} checks passed.")
assert not fails, f"Failed checks: {fails}"
