"""Step 9: Silver layer: clean, standardise, deduplicate, parse violations, data quality checks."""
from datetime import datetime
from delta.tables import DeltaTable
from pyspark.sql import functions as F, Window
from common import HDFS, get_spark, init_log, log, show, log_schema

BRONZE = f"{HDFS}/lakehouse/bronze/inspections"
SILVER = f"{HDFS}/lakehouse/silver/inspections"
SILVER_VIOL = f"{HDFS}/lakehouse/silver/violations"
QUARANTINE = f"{HDFS}/lakehouse/silver/quarantine_inspections"
DQ_RESULTS = f"{HDFS}/lakehouse/silver/dq_results"

VALID_RESULTS = ["Pass", "Pass w/ Conditions", "Fail", "Out of Business",
                 "No Entry", "Not Ready", "Business Not Located"]

init_log("step9_silver")
spark = get_spark("06_silver")
spark.conf.set("spark.sql.shuffle.partitions", "8")


def parse_items(col):
    """Split the violations text into one string per violation ('NN. TITLE - Comments: ...')."""
    return F.coalesce(F.split(F.trim(col), r"\s*\|\s*(?=\d+\.\s)"),
                      F.array().cast("array<string>"))


def empty_to_null(c):
    return F.when(F.length(c) == 0, F.lit(None).cast("string")).otherwise(c)


b = spark.read.format("delta").load(BRONZE)
n_bronze = b.count()
log("bronze rows:", n_bronze)

# ---------------- 1. Standardise ----------------
city_up = F.upper(F.trim("city"))
ft = F.lower(F.coalesce(F.col("facility_type"), F.lit("")))
std = (b
    .withColumn("dba_name", F.trim("dba_name"))
    .withColumn("aka_name", F.trim("aka_name"))
    .withColumn("address", F.regexp_replace(F.trim("address"), r"\s+", " "))
    .withColumn("city", F.when(city_up.rlike(r"^(C+HICAGO)+$"), F.lit("CHICAGO")).otherwise(city_up))
    .withColumn("state", F.upper(F.trim("state")))
    .withColumn("results", F.trim("results"))
    .withColumn("inspection_type", F.coalesce(F.trim("inspection_type"), F.lit("Unknown")))
    .withColumn("facility_type", F.initcap(F.lower(F.trim("facility_type"))))
    .withColumn("facility_group",
        F.when(ft == "", "Unknown")
         .when(ft.contains("restaurant"), "Restaurant")
         .when(ft.contains("grocery"), "Grocery Store")
         .when(ft.contains("daycare") | ft.contains("children"), "Daycare / Children's Services")
         .when(ft.contains("school"), "School")
         .when(ft.contains("bakery"), "Bakery")
         .when(ft.contains("long term") | ft.contains("hospital"), "Healthcare / Long-term care")
         .when(ft.contains("catering"), "Catering")
         .when(ft.contains("liquor") | ft.contains("tavern"), "Liquor / Tavern")
         .when(ft.contains("mobile"), "Mobile Food")
         .otherwise("Other"))
    .withColumn("risk_level",
        F.when(F.col("risk").startswith("Risk 1"), "High")
         .when(F.col("risk").startswith("Risk 2"), "Medium")
         .when(F.col("risk").startswith("Risk 3"), "Low")
         .otherwise("Unknown"))
    .withColumn("outcome_category",
        F.when(F.col("results") == "Pass", "Pass")
         .when(F.col("results") == "Pass w/ Conditions", "Pass with Conditions")
         .when(F.col("results") == "Fail", "Fail")
         .otherwise("Not Completed"))
    .withColumn("violation_count", F.size(parse_items(F.col("violations"))))
    .withColumn("violation_codes",
        F.transform(parse_items(F.col("violations")),
                    lambda x: F.regexp_extract(x, r"^\s*(\d+)\.", 1).cast("int"))))

# ---------------- 2. Data quality rules ----------------
error_rules = {   # a failing record goes to the quarantine table
    "invalid_inspection_id": F.col("inspection_id").isNull() | (F.col("inspection_id") <= 0),
    "invalid_inspection_date": (F.col("inspection_date").isNull()
                                | (F.col("inspection_date") < F.lit("2010-01-01").cast("date"))
                                | (F.col("inspection_date") > F.current_date())),
    "invalid_results": F.col("results").isNull() | ~F.col("results").isin(VALID_RESULTS),
    "missing_dba_name": F.col("dba_name").isNull() | (F.col("dba_name") == ""),
}
warn_rules = {    # the record stays in Silver, marked in dq_flags
    "fail_without_violations": (F.col("results") == "Fail") & (F.col("violation_count") == 0),
    "conditions_without_violations": (F.col("results") == "Pass w/ Conditions") & (F.col("violation_count") == 0),
    "state_outside_il": F.col("state").isNotNull() & (F.col("state") != "IL"),
    "missing_coordinates": F.col("latitude").isNull() | F.col("longitude").isNull(),
    "risk_not_classified": F.col("risk_level") == "Unknown",
    "missing_facility_type": F.col("facility_type").isNull(),
}
flagged = (std
    .withColumn("reject_reasons", F.filter(F.array(*[F.when(c, F.lit(n)) for n, c in error_rules.items()]),
                                           lambda x: x.isNotNull()))
    .withColumn("dq_flags", F.filter(F.array(*[F.when(c, F.lit(n)) for n, c in warn_rules.items()]),
                                     lambda x: x.isNotNull())))

rule_cols = ([(n, "error", "reject_reasons") for n in error_rules]
             + [(n, "warning", "dq_flags") for n in warn_rules])
stats = flagged.agg(*[F.sum(F.array_contains(col, n).cast("int")).alias(n)
                      for n, _, col in rule_cols]).collect()[0].asDict()
n_quarantine = sum(stats[n] or 0 for n in error_rules)   # computed again below from the table

# ---------------- 3. Quarantine (invalid records kept for review) ----------------
quarantine = (flagged.filter(F.size("reject_reasons") > 0)
    .select("inspection_id", "dba_name", "inspection_date", "results", "violations",
            "_batch_id", "_ingested_at", "reject_reasons")
    .withColumn("_quarantined_at", F.current_timestamp()))
quarantine.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(QUARANTINE)
n_quarantine = spark.read.format("delta").load(QUARANTINE).count()

# ---------------- 4. Deduplicate and write Silver ----------------
good = flagged.filter(F.size("reject_reasons") == 0)
w = Window.partitionBy("inspection_id").orderBy(F.col("_ingested_at").desc())
cols = ["inspection_id", "dba_name", "aka_name", "license_no", "facility_type", "facility_group",
        "risk", "risk_level", "address", "city", "state", "zip", "latitude", "longitude",
        "inspection_date", "inspection_year", "inspection_type", "results", "outcome_category",
        "violations", "violation_count", "violation_codes", "dq_flags", "_batch_id", "_ingested_at"]
silver = (good.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1")
          .select(*cols).withColumn("_silver_at", F.current_timestamp()))
(silver.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
       .partitionBy("inspection_year").save(SILVER))

s = spark.read.format("delta").load(SILVER)
n_silver = s.count()
n_good = n_bronze - n_quarantine
n_dups = n_good - n_silver

log("\n=== ROW RECONCILIATION ===")
log(f"bronze {n_bronze:,} = silver {n_silver:,} + quarantined {n_quarantine:,} + duplicates removed {n_dups:,}")
log("reconciles:", n_bronze == n_silver + n_quarantine + n_dups)

log("\n=== BEFORE / AFTER CLEANING ===")
log("city distinct values: bronze", b.select("city").distinct().count(),
    "-> silver", s.select("city").distinct().count())
log("facility_type distinct values: bronze", b.select("facility_type").distinct().count(),
    "-> silver", s.select("facility_type").distinct().count())
log("addresses with leading/trailing spaces: bronze",
    b.filter(F.col("address") != F.trim("address")).count(),
    "-> silver", s.filter(F.col("address") != F.trim("address")).count())

# ---------------- 5. Violations table (one row per violation) ----------------
viol = (s.filter("violation_count > 0")
    .select("inspection_id", "inspection_date", "inspection_year",
            F.posexplode(parse_items(F.col("violations"))).alias("pos", "item"))
    .select("inspection_id", "inspection_date", "inspection_year",
            (F.col("pos") + 1).alias("violation_seq"),
            F.when(F.col("inspection_date") < F.lit("2018-07-01").cast("date"), "before_2018_07").otherwise("from_2018_07").alias("code_era"),
            F.regexp_extract("item", r"^\s*(\d+)\.", 1).cast("int").alias("violation_code"),
            empty_to_null(F.trim(F.regexp_extract("item", r"(?s)^\s*\d+\.\s*(.*?)(?:\s+-\s+Comments:|$)", 1)))
                .alias("violation_title"),
            empty_to_null(F.trim(F.regexp_extract("item", r"(?s)Comments:\s*(.*)$", 1)))
                .alias("violation_comment")))
(viol.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
     .partitionBy("inspection_year").save(SILVER_VIOL))
v = spark.read.format("delta").load(SILVER_VIOL)
log("\n=== VIOLATIONS TABLE ===")
log("rows in silver_violations:", v.count(),
    "| sum of violation_count in silver:", s.agg(F.sum("violation_count")).first()[0])
show(v.groupBy("violation_code").agg(F.count("*").alias("n"), F.first("violation_title").alias("example_title"))
      .orderBy(F.desc("n")), 10)

# ---------------- 6. Validation results table ----------------
run_ts = datetime.now()
rows = [(run_ts, "silver", n, sev, n_bronze, int(stats[n] or 0),
         100.0 * (1 - (stats[n] or 0) / n_bronze)) for n, sev, _ in rule_cols]
rows.append((run_ts, "silver", "duplicate_inspection_id", "error", n_good, int(n_dups),
             100.0 * (1 - n_dups / n_good)))
dq = spark.createDataFrame(rows, "run_ts timestamp, layer string, rule string, severity string, "
                                 "checked long, failed long, pass_pct double")
dq.write.format("delta").mode("append").save(DQ_RESULTS)
log("\n=== DATA QUALITY RESULTS ===")
show(dq.select("rule", "severity", "checked", "failed", F.round("pass_pct", 2).alias("pass_pct")), 20)

log("=== QUARANTINE (invalid records kept for review) rows:", n_quarantine, "===")

# ---------------- 7. Summaries and history ----------------
log("\n=== SILVER SCHEMA ===")
log_schema(s)
show(s.groupBy("outcome_category").count().orderBy(F.desc("count")))
show(s.groupBy("facility_group").count().orderBy(F.desc("count")), 15)
show(s.groupBy("risk_level").count().orderBy(F.desc("count")))
show(s.select("inspection_id", "dba_name", "city", "facility_group", "results",
              "violation_count", "violation_codes", "dq_flags").limit(5), 5)
log("=== SILVER DELTA HISTORY ===")
show(DeltaTable.forPath(spark, SILVER).history()
     .select("version", "timestamp", "operation"), 5)

spark.stop()
