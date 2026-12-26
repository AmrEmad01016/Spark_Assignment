"""Step 14: findings for Part 4: query results are printed and exported as small CSV files for the charts."""
import csv
import os
from pyspark.sql import functions as F, Window
from common import HDFS, get_spark, init_log, log, show

SILVER = f"{HDFS}/lakehouse/silver/inspections"
GOLD = f"{HDFS}/lakehouse/gold"
OUT = "/project/results"

init_log("step14_findings")
spark = get_spark("12_findings")
spark.conf.set("spark.sql.shuffle.partitions", "8")
os.makedirs(OUT, exist_ok=True)


def export(df, name):
    rows = df.collect()
    with open(f"{OUT}/{name}.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(df.columns)
        w.writerows([list(r) for r in rows])
    log(f"exported results/{name}.csv ({len(rows)} rows)")


s = spark.read.format("delta").load(SILVER)
oc = F.col("outcome_category")
done = s.filter(oc.isin("Pass", "Pass with Conditions", "Fail"))
is_fail = (oc == "Fail").cast("int")
overall = done.agg(F.round(100 * F.avg(is_fail), 2)).first()[0]
log("overall failure rate among completed inspections (%):", overall)


def rate_by(col):
    return (done.groupBy(col)
                .agg(F.count("*").alias("completed"),
                     F.round(100 * F.avg(is_fail), 2).alias("failure_rate_pct"))
                .withColumn("overall_failure_pct", F.lit(overall)))


log("\n=== FINDING 1a: failure rate by facility group ===")
fac = rate_by("facility_group").orderBy(F.desc("failure_rate_pct"))
show(fac, 15)
export(fac, "failure_by_facility")

log("=== FINDING 1b: failure rate by risk level ===")
risk = rate_by("risk_level").orderBy("risk_level")
show(risk, 10)
export(risk, "failure_by_risk")

log("=== FINDING 2: failure rate by year ===")
yr = rate_by("inspection_year").orderBy("inspection_year")
show(yr, 20)
export(yr, "failure_by_year")

log("=== FINDING 3: violations most associated with failed inspections (per code era) ===")
gv = spark.read.format("delta").load(f"{GOLD}/top_violations").filter("inspections_affected >= 1000")
w = Window.partitionBy("code_era").orderBy(F.desc("pct_of_affected_that_failed"))
viol = (gv.withColumn("rk", F.row_number().over(w)).filter("rk <= 8")
          .select("code_era", "violation_code", "violation_title", "inspections_affected",
                  "pct_of_affected_that_failed")
          .withColumn("overall_failure_pct", F.lit(overall))
          .orderBy("code_era", F.desc("pct_of_affected_that_failed")))
show(viol, 20)
export(viol, "violations_failure_link")

log("=== FINDING 4: zip codes with the highest and lowest failure rates ===")
z = spark.read.format("delta").load(f"{GOLD}/zip_summary")
top = z.orderBy(F.desc("failure_rate_pct")).limit(10).withColumn("group", F.lit("highest"))
bot = z.orderBy("failure_rate_pct").limit(10).withColumn("group", F.lit("lowest"))
zz = (top.unionByName(bot).select("group", "zip", "completed", "fail", "failure_rate_pct")
         .orderBy(F.desc("failure_rate_pct")))
show(zz, 25)
export(zz, "zip_extremes")

spark.stop()
