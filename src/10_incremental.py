"""Step 12: incremental, idempotent batch pipeline: Parquet -> Bronze -> Silver -> Gold (Delta MERGE).

Usage:  10_incremental.py [reset] <batch numbers>
   1 2 3 4        process the batches in order (batch 1 creates the tables = initial load)
   3              re-run one batch (must not create duplicates)
   reset 1 2 3 4  delete the incremental tables first, then process
"""
import sys
from delta.tables import DeltaTable
from pyspark.sql import functions as F, Window
from common import HDFS, PARQUET, get_spark, init_log, log, show, timed
from transforms import SILVER_COLS, standardise, add_dq, violations_from, monthly_outcomes

BATCHES = {1: ("2010-01-01", "2019-12-31"),
           2: ("2020-01-01", "2022-12-31"),
           3: ("2023-01-01", "2025-12-31"),
           4: ("2026-01-01", "2026-12-31")}
INC = f"{HDFS}/lakehouse/inc"
BRONZE = f"{INC}/bronze/inspections"
SILVER = f"{INC}/silver/inspections"
SILVER_VIOL = f"{INC}/silver/violations"
QUARANTINE = f"{INC}/silver/quarantine_inspections"
GOLD_MONTHLY = f"{INC}/gold/monthly_outcomes"
FULL = f"{HDFS}/lakehouse"

args = sys.argv[1:]
do_reset = "reset" in args
batches = [int(a) for a in args if a != "reset"]
if not batches:
    sys.exit("usage: 10_incremental.py [reset] <batch numbers 1-4 ...>")

init_log("step12_incremental_" + ("reset_" if do_reset else "") + "_".join(map(str, batches)))
spark = get_spark("10_incremental")
spark.conf.set("spark.sql.shuffle.partitions", "8")

if do_reset:
    jp = spark._jvm.org.apache.hadoop.fs.Path(INC)
    jp.getFileSystem(spark._jsc.hadoopConfiguration()).delete(jp, True)
    log("reset: deleted", INC)


def dedupe(df):
    w = Window.partitionBy("inspection_id").orderBy(F.col("_ingested_at").desc())
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def describe_last(path, label):
    h = DeltaTable.forPath(spark, path).history(1).collect()[0]
    m = h["operationMetrics"]
    if h["operation"] == "MERGE":
        what = f"MERGE inserted={m.get('numTargetRowsInserted')} updated={m.get('numTargetRowsUpdated')}"
    else:
        what = f"{h['operation']} rows={m.get('numOutputRows')}"
    log(f"  {label:<22} version {h['version']:<3} {what}")


def upsert(df, path, label):
    """First load creates the table; afterwards MERGE on the business key (safe to re-run)."""
    if not DeltaTable.isDeltaTable(spark, path):
        df.write.format("delta").partitionBy("inspection_year").save(path)
    else:
        (DeltaTable.forPath(spark, path).alias("t")
            .merge(df.alias("s"), "t.inspection_id = s.inspection_id AND t.inspection_year = s.inspection_year")
            .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
    describe_last(path, label)


def write_range(df, path, ylo, yhi, label):
    """Idempotent partition overwrite: replace all rows of these years (create the table on first use)."""
    w = df.write.format("delta").partitionBy("inspection_year")
    if DeltaTable.isDeltaTable(spark, path):
        w = w.mode("overwrite").option("replaceWhere",
                                       f"inspection_year >= {ylo} AND inspection_year <= {yhi}")
    w.save(path)
    describe_last(path, label)


def table_stats(label):
    s = spark.read.format("delta").load(SILVER)
    r = s.agg(F.count("*"), F.countDistinct("inspection_id")).first()
    b = spark.read.format("delta").load(BRONZE).count()
    log(f"  {label}: bronze {b:,} | silver {r[0]:,} | distinct silver ids {r[1]:,} | duplicates {r[0] - r[1]}")


for n in batches:
    lo, hi = BATCHES[n]
    ylo, yhi = int(lo[:4]), int(hi[:4])
    first = not DeltaTable.isDeltaTable(spark, BRONZE)
    log(f"\n##### BATCH {n}: inspection_date {lo} .. {hi} "
        + ("(initial load)" if first else "(incremental)") + " #####")
    with timed(f"batch {n} total"):
        src = spark.read.parquet(PARQUET).filter(F.col("inspection_date").between(lo, hi))
        batch = dedupe(src.withColumn("_ingested_at", F.current_timestamp())
                          .withColumn("_source_file", F.input_file_name())
                          .withColumn("_batch_id", F.lit(f"batch_{n}")))
        log(f"  source rows in batch: {batch.count():,}")

        # ---- Bronze ----
        upsert(batch, BRONZE, "bronze")

        # ---- Silver: clean only this batch's years, quarantine invalid rows, MERGE ----
        b = spark.read.format("delta").load(BRONZE).filter(F.col("inspection_year").between(ylo, yhi))
        flagged = add_dq(standardise(b))
        quarantine = (flagged.filter(F.size("reject_reasons") > 0)
            .select("inspection_id", "inspection_year", "dba_name", "inspection_date", "results",
                    "violations", "_batch_id", "_ingested_at", "reject_reasons")
            .withColumn("_quarantined_at", F.current_timestamp()))
        upsert(quarantine, QUARANTINE, "quarantine")
        good = dedupe(flagged.filter(F.size("reject_reasons") == 0))
        upsert(good.select(*SILVER_COLS).withColumn("_silver_at", F.current_timestamp()), SILVER, "silver")

        # ---- Violations and Gold: replace the batch's years ----
        s_batch = spark.read.format("delta").load(SILVER).filter(F.col("inspection_year").between(ylo, yhi))
        write_range(violations_from(s_batch), SILVER_VIOL, ylo, yhi, "silver_violations")
        write_range(monthly_outcomes(s_batch), GOLD_MONTHLY, ylo, yhi, "gold_monthly_outcomes")
    table_stats(f"after batch {n}")

log("\n=== SILVER ROWS BY BATCH ===")
show(spark.read.format("delta").load(SILVER).groupBy("_batch_id").count().orderBy("_batch_id"), 10)

log("##### VALIDATION AGAINST THE FULL-LOAD TABLES #####")
inc_s = spark.read.format("delta").load(SILVER)
full_s = spark.read.format("delta").load(f"{FULL}/silver/inspections")
n_inc, n_full = inc_s.count(), full_s.count()
log(f"incremental silver rows {n_inc:,} | full-load silver rows {n_full:,}")
if n_inc == n_full:
    key = ["inspection_id", "dba_name", "address", "city", "state", "facility_type", "facility_group",
           "risk_level", "results", "outcome_category", "violation_count", "inspection_date"]
    d1 = full_s.select(key).exceptAll(inc_s.select(key)).count()
    d2 = inc_s.select(key).exceptAll(full_s.select(key)).count()
    log(f"rows only in full-load silver: {d1} | only in incremental silver: {d2} | identical: {d1 == 0 and d2 == 0}")
    gi = spark.read.format("delta").load(GOLD_MONTHLY)
    gf = spark.read.format("delta").load(f"{FULL}/gold/monthly_outcomes")
    cols = gf.columns
    g1 = gf.select(cols).exceptAll(gi.select(cols)).count()
    g2 = gi.select(cols).exceptAll(gf.select(cols)).count()
    log(f"gold monthly rows only in full-load: {g1} | only in incremental: {g2} | identical: {g1 == 0 and g2 == 0}")
    vi = spark.read.format("delta").load(SILVER_VIOL).count()
    vf = spark.read.format("delta").load(f"{FULL}/silver/violations").count()
    log(f"violations rows: incremental {vi:,} | full-load {vf:,} | equal: {vi == vf}")
else:
    log("validation skipped: not all batches are loaded yet")

spark.stop()
