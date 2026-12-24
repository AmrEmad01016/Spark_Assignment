"""Step 1: load the raw CSV with an explicit schema, validate it, write partitioned Parquet."""
from pyspark.sql import functions as F
from common import (PARQUET, RAW_CSV, get_spark, init_log, log, show,
                    log_schema, timed, read_raw_csv)

init_log("step4_csv_to_parquet")
spark = get_spark("01_csv_to_parquet")

# ---- 1. Load the CSV with the explicit schema ----
raw = read_raw_csv(spark)
log("=== Explicit schema ===")
log_schema(raw)

# ---- 2. Row count and null counts per column (one pass) ----
with timed("row count + null counts (CSV, explicit schema)"):
    agg = raw.agg(F.count("*").alias("rows"),
                  *[F.sum(F.col(c).isNull().cast("int")).alias(c) for c in raw.columns])
    result = agg.collect()[0].asDict()
log("rows:", result.pop("rows"))
log("=== Null counts per column ===")
for col_name, nulls in result.items():
    log(f"{col_name:18}{nulls:>10,}")

# ---- 3. Did the typed columns parse correctly? Compare with a text-only read ----
as_text = (spark.read.option("header", True).option("escape", '"').csv(RAW_CSV))
text_cols = {"inspection_id": "Inspection ID", "license_no": "License #",
             "inspection_date": "Inspection Date", "latitude": "Latitude",
             "longitude": "Longitude"}
text_nulls = as_text.agg(*[F.sum(F.col(v).isNull().cast("int")).alias(k)
                           for k, v in text_cols.items()]).collect()[0].asDict()
log("=== Typed columns: nulls after parsing vs nulls in the raw text ===")
for k in text_cols:
    flag = "OK" if text_nulls[k] == result[k] else "PARSING PROBLEM"
    log(f"{k:18} text={text_nulls[k]:>8,}  typed={result[k]:>8,}  {flag}")

# ---- 4. Write Parquet, partitioned by inspection year (one file per year) ----
df = raw.withColumn("inspection_year", F.year("inspection_date"))
with timed("write Parquet (snappy, partitioned by inspection_year)"):
    (df.repartition("inspection_year")
       .write.mode("overwrite")
       .option("compression", "snappy")
       .partitionBy("inspection_year")
       .parquet(PARQUET))

# ---- 5. Read it back and verify ----
pq = spark.read.parquet(PARQUET)
log("=== Parquet schema ===")
log_schema(pq)
log("parquet rows:", pq.count())
log("=== Rows per inspection_year partition ===")
show(pq.groupBy("inspection_year").count().orderBy("inspection_year"), 30)

spark.stop()
