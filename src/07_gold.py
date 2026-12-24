"""Step 10 (revised): Gold layer. Violation codes are grouped per code era (the codes changed in July 2018)."""
from pyspark.sql import functions as F, Window
from common import HDFS, get_spark, init_log, log, show

SILVER = f"{HDFS}/lakehouse/silver/inspections"
SILVER_VIOL = f"{HDFS}/lakehouse/silver/violations"
GOLD = f"{HDFS}/lakehouse/gold"

init_log("step10_gold")
spark = get_spark("07_gold")
spark.conf.set("spark.sql.shuffle.partitions", "8")

s = spark.read.format("delta").load(SILVER)
v = spark.read.format("delta").load(SILVER_VIOL)

oc = F.col("outcome_category")
completed = oc.isin("Pass", "Pass with Conditions", "Fail")
is_fail = (oc == "Fail").cast("int")
many_violations = F.col("violation_count") >= 5
era = F.when(F.col("inspection_date") < F.lit("2018-07-01").cast("date"),
             "before_2018_07").otherwise("from_2018_07")


def save(df, name):
    (df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
       .save(f"{GOLD}/{name}"))
    n = spark.read.format("delta").load(f"{GOLD}/{name}").count()
    log(f"gold_{name}: {n:,} rows")


# ---- Gold 1: overall KPIs (one row) ----
base = s.agg(
    F.count("*").alias("total_inspections"),
    F.sum(completed.cast("int")).alias("completed_inspections"),
    F.sum(is_fail).alias("failed_inspections"),
    F.sum((oc == "Pass").cast("int")).alias("clean_pass_inspections"),
    F.sum((oc == "Not Completed").cast("int")).alias("not_completed_inspections"),
    F.sum(F.when(completed, F.col("violation_count")).otherwise(0)).alias("violations_in_completed"),
    F.sum((completed & many_violations).cast("int")).alias("with_5plus_violations"))
kpi = (base
    .withColumn("kpi1_failure_rate_pct", F.round(100 * F.col("failed_inspections") / F.col("completed_inspections"), 2))
    .withColumn("kpi2_clean_pass_rate_pct", F.round(100 * F.col("clean_pass_inspections") / F.col("completed_inspections"), 2))
    .withColumn("kpi3_not_completed_rate_pct", F.round(100 * F.col("not_completed_inspections") / F.col("total_inspections"), 2))
    .withColumn("kpi4_avg_violations_per_inspection", F.round(F.col("violations_in_completed") / F.col("completed_inspections"), 2))
    .withColumn("kpi5_5plus_violations_rate_pct", F.round(100 * F.col("with_5plus_violations") / F.col("completed_inspections"), 2))
    .withColumn("_built_at", F.current_timestamp()))
save(kpi, "kpi_overall")
krow = spark.read.format("delta").load(f"{GOLD}/kpi_overall").collect()[0].asDict()
log("\n=== OVERALL KPIs ===")
for k, val in krow.items():
    log(f"{k:38}{val}")

# ---- Gold 2: monthly trend ----
monthly = (s.withColumn("month", F.month("inspection_date"))
    .groupBy("inspection_year", "month")
    .agg(F.count("*").alias("inspections"),
         F.sum(completed.cast("int")).alias("completed"),
         F.sum((oc == "Pass").cast("int")).alias("pass"),
         F.sum((oc == "Pass with Conditions").cast("int")).alias("pass_with_conditions"),
         F.sum(is_fail).alias("fail"),
         F.sum((oc == "Not Completed").cast("int")).alias("not_completed"),
         F.round(F.avg(F.when(completed, F.col("violation_count"))), 2).alias("avg_violations"))
    .withColumn("failure_rate_pct", F.round(100 * F.col("fail") / F.col("completed"), 2)))
save(monthly, "monthly_outcomes")

# ---- Gold 3: risk x facility group ----
risk_fac = (s.groupBy("risk_level", "facility_group")
    .agg(F.count("*").alias("inspections"),
         F.sum(completed.cast("int")).alias("completed"),
         F.sum(is_fail).alias("fail"),
         F.round(F.avg(F.when(completed, F.col("violation_count"))), 2).alias("avg_violations"))
    .withColumn("failure_rate_pct", F.round(100 * F.col("fail") / F.col("completed"), 2)))
save(risk_fac, "outcomes_by_risk_facility")

# ---- Gold 4: violation codes, per code era, completed inspections only ----
completed_by_era = {r["era"]: r["n"] for r in
                    s.filter(completed).groupBy(era.alias("era")).agg(F.count("*").alias("n")).collect()}
log("\ncompleted inspections per code era:", completed_by_era)
era_total = F.create_map(*[x for k, n in completed_by_era.items() for x in (F.lit(k), F.lit(n))])

vj = (v.join(s.select("inspection_id", "outcome_category"), "inspection_id")
       .filter(F.col("outcome_category").isin("Pass", "Pass with Conditions", "Fail")))

tc = vj.groupBy("code_era", "violation_code", "violation_title").count()
multi = tc.groupBy("code_era", "violation_code").agg(F.count("*").alias("titles")).filter("titles > 1")
n_pairs = tc.select("code_era", "violation_code").distinct().count()
log("(era, code) pairs:", n_pairs, "| pairs with more than one distinct title:", multi.count())
if multi.count() > 0:
    show(tc.join(multi, ["code_era", "violation_code"]).orderBy("code_era", "violation_code", F.desc("count")), 12)

w = Window.partitionBy("code_era", "violation_code").orderBy(F.desc("count"), "violation_title")
main_title = (tc.withColumn("rn", F.row_number().over(w)).filter("rn = 1")
                .select("code_era", "violation_code", "violation_title"))

agg = (vj.groupBy("code_era", "violation_code")
         .agg(F.count("*").alias("occurrences"),
              F.countDistinct("inspection_id").alias("inspections_affected"),
              F.countDistinct(F.when(F.col("outcome_category") == "Fail", F.col("inspection_id")))
                  .alias("failed_inspections_affected")))
top_viol = (agg.join(main_title, ["code_era", "violation_code"])
    .withColumn("completed_in_era", era_total[F.col("code_era")])
    .withColumn("pct_of_completed_inspections",
                F.round(100 * F.col("inspections_affected") / F.col("completed_in_era"), 2))
    .withColumn("pct_of_affected_that_failed",
                F.round(100 * F.col("failed_inspections_affected") / F.col("inspections_affected"), 2)))
save(top_viol, "top_violations")

# ---- Gold 5: zip codes (at least 300 completed inspections) ----
zips = (s.filter(completed & F.col("zip").isNotNull())
    .groupBy("zip")
    .agg(F.count("*").alias("completed"), F.sum(is_fail).alias("fail"))
    .filter("completed >= 300")
    .withColumn("failure_rate_pct", F.round(100 * F.col("fail") / F.col("completed"), 2)))
save(zips, "zip_summary")

# ---- Reconciliation: Gold totals must equal Silver ----
tot_m = spark.read.format("delta").load(f"{GOLD}/monthly_outcomes").agg(F.sum("inspections")).first()[0]
tot_r = spark.read.format("delta").load(f"{GOLD}/outcomes_by_risk_facility").agg(F.sum("inspections")).first()[0]
log("\nsilver rows:", s.count(), "| gold monthly total:", tot_m, "| gold risk x facility total:", tot_r)

gv = spark.read.format("delta").load(f"{GOLD}/top_violations")
for e in ["before_2018_07", "from_2018_07"]:
    log(f"\n=== TOP 10 VIOLATION CODES ({e}) ===")
    show(gv.filter(F.col("code_era") == e)
           .select("violation_code", "occurrences", "inspections_affected",
                   "pct_of_completed_inspections", "pct_of_affected_that_failed", "violation_title")
           .orderBy(F.desc("inspections_affected")).limit(10), 10)

log("=== FAILURE RATE BY RISK LEVEL ===")
show(s.filter(completed).groupBy("risk_level")
     .agg(F.count("*").alias("completed"), F.round(100 * F.avg(is_fail), 2).alias("failure_rate_pct"))
     .orderBy("risk_level"), 10)
log("=== FAILURE RATE BY FACILITY GROUP ===")
show(s.filter(completed).groupBy("facility_group")
     .agg(F.count("*").alias("completed"), F.round(100 * F.avg(is_fail), 2).alias("failure_rate_pct"))
     .orderBy(F.desc("completed")), 15)
log("=== FAILURE RATE BY YEAR ===")
show(s.filter(completed).groupBy("inspection_year")
     .agg(F.count("*").alias("completed"), F.round(100 * F.avg(is_fail), 2).alias("failure_rate_pct"))
     .orderBy("inspection_year"), 20)

spark.stop()
