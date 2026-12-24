"""Step 5: three equivalent analytical queries on CSV and Parquet: results, timings, plans."""
from pyspark.sql import functions as F
from common import (PARQUET, get_spark, init_log, log, show,
                    read_raw_csv, benchmark, log_plan)

init_log("step5_csv_vs_parquet")
spark = get_spark("02_csv_vs_parquet")
spark.conf.set("spark.sql.shuffle.partitions", "8")

csv_df = read_raw_csv(spark)
pq_df = spark.read.parquet(PARQUET)

is_fail = (F.col("results") == "Fail").cast("int")


def q1(df):
    """Q1: inspections and failure rate by risk level."""
    return (df.groupBy("risk")
              .agg(F.count("*").alias("inspections"),
                   F.round(F.avg(is_fail) * 100, 1).alias("fail_pct"))
              .orderBy("risk"))


def q2(df):
    """Q2: top 10 facility types by number of inspections, with failure rate."""
    return (df.groupBy("facility_type")
              .agg(F.count("*").alias("inspections"),
                   F.round(F.avg(is_fail) * 100, 1).alias("fail_pct"))
              .orderBy(F.desc("inspections"), "facility_type")
              .limit(10))


def q3_csv(df):
    """Q3: outcome counts for 2024 (CSV: filter on the year of the date)."""
    return (df.filter(F.year("inspection_date") == 2024)
              .groupBy("results").count().orderBy("results"))


def q3_parquet(df):
    """Q3: same question; Parquet is partitioned, so filter on the partition column."""
    return (df.filter(F.col("inspection_year") == 2024)
              .groupBy("results").count().orderBy("results"))


queries = [("Q1 fail rate by risk", q1, q1),
           ("Q2 top 10 facility types", q2, q2),
           ("Q3 outcomes in 2024", q3_csv, q3_parquet)]

summary = []
for label, f_csv, f_pq in queries:
    log(f"\n##### {label} #####")
    t_csv, rows_csv = benchmark(f"{label} | CSV", lambda: f_csv(csv_df))
    t_pq, rows_pq = benchmark(f"{label} | Parquet", lambda: f_pq(pq_df))
    same = [tuple(r) for r in rows_csv] == [tuple(r) for r in rows_pq]
    log(f"Results identical on CSV and Parquet: {same}")
    show(f_pq(pq_df))
    summary.append((label, sorted(t_csv)[1], sorted(t_pq)[1]))

log("\n=== SUMMARY (median of 3 runs, seconds) ===")
log(f"{'query':28}{'CSV':>8}{'Parquet':>10}{'speedup':>9}")
for label, c, p in summary:
    log(f"{label:28}{c:>8.1f}{p:>10.1f}{c / p:>8.1f}x")

log_plan(q3_csv(csv_df), "Q3 on CSV")
log_plan(q3_parquet(pq_df), "Q3 on Parquet (partition pruning)")
log_plan(q1(pq_df), "Q1 on Parquet (column pruning)")

spark.stop()
