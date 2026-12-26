"""Step 13: optimization experiments: partition pruning, caching, broadcast join (before/after)."""
import time
from pyspark.sql import functions as F
from common import HDFS, get_spark, init_log, log, show, benchmark, log_plan

SILVER = f"{HDFS}/lakehouse/silver/inspections"
SILVER_VIOL = f"{HDFS}/lakehouse/silver/violations"
GOLD_TOPV = f"{HDFS}/lakehouse/gold/top_violations"
UNPART = f"{HDFS}/lakehouse/opt/silver_unpartitioned"

init_log("step13_optimization")
spark = get_spark("11_optimization")
spark.conf.set("spark.sql.shuffle.partitions", "8")
spark.conf.set("spark.sql.adaptive.enabled", "false")
log("AQE disabled for the experiments: plans are final and comparisons deterministic")


def med(times):
    return sorted(times)[len(times) // 2]


def time_runs(label, fn, runs=3):
    times, out = [], None
    for _ in range(runs):
        t0 = time.time()
        out = fn()
        times.append(time.time() - t0)
    log(f"[BENCH] {label}: runs=" + ", ".join(f"{t:.1f}s" for t in times) + f" | median={med(times):.1f}s")
    return med(times), out


summary = []
completed = F.col("outcome_category").isin("Pass", "Pass with Conditions", "Fail")
silver = spark.read.format("delta").load(SILVER)

# =====================================================================
# 1. PARTITION PRUNING
# =====================================================================
log("\n##### 1. PARTITION PRUNING #####")
silver.repartition(8).write.format("delta").mode("overwrite").save(UNPART)
unpart = spark.read.format("delta").load(UNPART)
for name, path in [("partitioned by inspection_year", SILVER), ("unpartitioned copy (8 mixed files)", UNPART)]:
    d = spark.sql(f"DESCRIBE DETAIL delta.`{path}`").select("numFiles", "sizeInBytes").first()
    log(f"{name}: files={d['numFiles']}, size={d['sizeInBytes'] / 1024 / 1024:.1f} MB")


def slice_query(df, cond):
    return (df.filter(cond & completed)
              .groupBy("facility_group", "outcome_category")
              .agg(F.count("*").alias("inspections"),
                   F.round(F.avg("violation_count"), 2).alias("avg_violations"))
              .orderBy("facility_group", "outcome_category"))


v_a = lambda: slice_query(unpart, F.col("inspection_date").between("2024-01-01", "2024-12-31"))
v_b = lambda: slice_query(silver, F.year("inspection_date") == 2024)
v_c = lambda: slice_query(silver, F.col("inspection_year") == 2024)

t_a, r_a = benchmark("A: unpartitioned copy, filter on inspection_date", v_a, runs=5)
t_b, r_b = benchmark("B: partitioned table, filter year(inspection_date) = 2024 (cannot prune)", v_b, runs=5)
t_c, r_c = benchmark("C: partitioned table, filter inspection_year = 2024 (prunes)", v_c, runs=5)
norm = lambda rows: [tuple(r) for r in rows]
log("results identical (A = B = C):", norm(r_a) == norm(r_b) == norm(r_c))
show(v_c(), 20)
log_plan(v_a(), "A: unpartitioned copy")
log_plan(v_b(), "B: partitioned, filter on a function of the date")
log_plan(v_c(), "C: partitioned, filter on the partition column")
summary.append(("Partition pruning vs unpartitioned copy (A -> C)", med(t_a), med(t_c)))
summary.append(("Partition pruning vs non-prunable filter (B -> C)", med(t_b), med(t_c)))

# =====================================================================
# 2. CACHING
# =====================================================================
log("\n##### 2. CACHING #####")
base = (silver.filter(completed)
              .select("facility_group", "risk_level", "outcome_category", "violation_count", "inspection_year"))


def dash_queries(df):
    return [
        df.groupBy("facility_group").agg(F.round(F.avg((F.col("outcome_category") == "Fail").cast("int")), 4).alias("fail_rate")),
        df.groupBy("risk_level").agg(F.round(F.avg("violation_count"), 4).alias("avg_violations")),
        df.groupBy("inspection_year").count(),
        df.groupBy("outcome_category").agg(F.sum("violation_count").alias("violations")),
    ]


def run_dashboard(df):
    return [sorted(tuple(r) for r in q.collect()) for q in dash_queries(df)]


med_nc, out_nc = time_runs("dashboard of 4 queries, NOT cached", lambda: run_dashboard(base), runs=3)
log_plan(dash_queries(base)[0], "dashboard query WITHOUT cache (scans the Delta table)")
base_c = base.cache()
t0 = time.time()
n_cached = base_c.count()
mat = time.time() - t0
log(f"[TIMING] cache materialisation (count of {n_cached:,} rows): {mat:.1f} s")
med_c, out_c = time_runs("dashboard of 4 queries, CACHED", lambda: run_dashboard(base_c), runs=3)
log("results identical (cached = not cached):", out_nc == out_c)
if med_nc > med_c:
    log(f"break-even: the cache pays off after about {mat / (med_nc - med_c):.1f} dashboard runs")
try:
    for i in spark.sparkContext._jsc.sc().getRDDStorageInfo():
        log(f"cached data: partitions={i.numCachedPartitions()} memory={i.memSize() / 1024 / 1024:.1f} MB "
            f"disk={i.diskSize() / 1024 / 1024:.1f} MB")
except Exception as e:
    log("storage info not available:", e)
pass  # plan is now printed before cache()
log_plan(dash_queries(base_c)[0], "dashboard query WITH cache (InMemoryTableScan)")
base_c.unpersist()
summary.append(("Caching: 4-query dashboard (no cache -> cached)", med_nc, med_c))

# =====================================================================
# 3. BROADCAST JOIN
# =====================================================================
log("\n##### 3. BROADCAST JOIN #####")
v = spark.read.format("delta").load(SILVER_VIOL).select("code_era", "violation_code")
dim = spark.read.format("delta").load(GOLD_TOPV).select("code_era", "violation_code", "violation_title")
log(f"violations rows: {v.count():,} | dimension rows: {dim.count():,}")


def join_query(use_hint):
    d = F.broadcast(dim) if use_hint else dim
    return (v.join(d, ["code_era", "violation_code"], "left")
             .groupBy("violation_title").count()
             .orderBy(F.desc("count"), "violation_title").limit(10))


spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
t_smj, r_smj = benchmark("join WITHOUT broadcast (sort-merge join)", lambda: join_query(False), runs=5)
t_bhj, r_bhj = benchmark("join WITH broadcast hint (broadcast hash join)", lambda: join_query(True), runs=5)
log("results identical:", norm(r_smj) == norm(r_bhj))
show(join_query(True), 10)
log_plan(join_query(False), "join WITHOUT broadcast")
log_plan(join_query(True), "join WITH broadcast")
summary.append(("Broadcast join (sort-merge -> broadcast hash)", med(t_smj), med(t_bhj)))

# =====================================================================
log("\n=== SUMMARY (median of runs, seconds) ===")
log(f"{'experiment':58}{'before':>8}{'after':>8}{'speedup':>9}")
for label, b, a in summary:
    log(f"{label:58}{b:>8.1f}{a:>8.1f}{b / a:>8.1f}x")
spark.stop()
