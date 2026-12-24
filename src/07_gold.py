"""Step 10: Gold layer: analytical tables and KPIs built from Silver."""
from pyspark.sql import functions as F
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
has_critical = F.exists("violation_codes", lambda c: c <= 14)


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
    F.sum((completed & has_critical).cast("int")).alias("with_critical_violation"))
kpi = (base
    .withColumn("kpi1_failure_rate_pct", F.round(100 * F.col("failed_inspections") / F.col("completed_inspections"), 2))
    .withColumn("kpi2_clean_pass_rate_pct", F.round(100 * F.col("clean_pass_inspections") / F.col("completed_inspections"), 2))
    .withColumn("kpi3_not_completed_rate_pct", F.round(100 * F.col("not_completed_inspections") / F.col("total_inspections"), 2))
    .withColumn("kpi4_avg_violations_per_inspection", F.round(F.col("violations_in_completed") / F.col("completed_inspections"), 2))
    .withColumn("kpi5_critical_violation_rate_pct", F.round(100 * F.col("with_critical_violation") / F.col("completed_inspections"), 2))
    .withColumn("_built_at", F.current_timestamp()))
save(kpi, "kpi_overall")
krow = spark.read.format("delta").load(f"{GOLD}/kpi_overall").collect()[0].asDict()
log("\n=== OVERALL KPIs ===")
for k, val in krow.items():
    log(f"{k:38}{val}")
completed_total = krow["completed_inspections"]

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

# ---- Gold 4: violation codes ----
vj = v.join(s.select("inspection_id", "outcome_category"), "inspection_id")
top_viol = (vj.groupBy("violation_code")
    .agg(F.count("*").alias("occurrences"),
         F.countDistinct("inspection_id").alias("inspections_affected"),
         F.countDistinct(F.when(F.col("outcome_category") == "Fail", F.col("inspection_id"))).alias("failed_inspections_affected"),
         F.max("violation_title").alias("violation_title"))
    .withColumn("pct_of_completed_inspections", F.round(100 * F.col("inspections_affected") / F.lit(completed_total), 2))
    .withColumn("pct_of_affected_that_failed", F.round(100 * F.col("failed_inspections_affected") / F.col("inspections_affected"), 2)))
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

log("\n=== TOP 10 VIOLATION CODES ===")
show(spark.read.format("delta").load(f"{GOLD}/top_violations")
     .select("violation_code", "occurrences", "inspections_affected",
             "pct_of_completed_inspections", "pct_of_affected_that_failed", "violation_title")
     .orderBy(F.desc("occurrences")).limit(10), 10)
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
