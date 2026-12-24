"""Shared configuration, explicit schema and helpers for the Chicago Food Inspections project."""
import os
import time
from contextlib import contextmanager

from pyspark.sql import SparkSession
from pyspark.sql.types import (StructType, StructField, StringType,
                               LongType, DoubleType, DateType)

HDFS = "hdfs://namenode:9000"
RAW_CSV = f"{HDFS}/lakehouse/raw/Food_Inspections.csv"
PARQUET = f"{HDFS}/lakehouse/parquet/inspections"
EVIDENCE_DIR = "/project/evidence"

# Explicit schema (the CSV header names are replaced by these, by position)
INSPECTION_SCHEMA = StructType([
    StructField("inspection_id", LongType(), True),
    StructField("dba_name", StringType(), True),
    StructField("aka_name", StringType(), True),
    StructField("license_no", LongType(), True),
    StructField("facility_type", StringType(), True),
    StructField("risk", StringType(), True),
    StructField("address", StringType(), True),
    StructField("city", StringType(), True),
    StructField("state", StringType(), True),
    StructField("zip", StringType(), True),
    StructField("inspection_date", DateType(), True),
    StructField("inspection_type", StringType(), True),
    StructField("results", StringType(), True),
    StructField("violations", StringType(), True),
    StructField("latitude", DoubleType(), True),
    StructField("longitude", DoubleType(), True),
    StructField("location", StringType(), True),
])


def get_spark(app_name):
    spark = SparkSession.builder.appName(app_name).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def read_raw_csv(spark):
    """Read the raw CSV with the explicit schema (no schema inference)."""
    return (spark.read
            .option("header", True)
            .option("escape", '"')
            .option("dateFormat", "MM/dd/yyyy")
            .schema(INSPECTION_SCHEMA)
            .csv(RAW_CSV))


# ---- logging helpers: print and also save to evidence/<name>.txt ----
_log_file = None


def init_log(name):
    global _log_file
    try:
        os.makedirs(EVIDENCE_DIR, exist_ok=True)
        _log_file = os.path.join(EVIDENCE_DIR, name + ".txt")
        open(_log_file, "w").close()
    except Exception:
        _log_file = None


def log(*parts):
    text = " ".join(str(p) for p in parts)
    print(text, flush=True)
    if _log_file:
        with open(_log_file, "a", encoding="utf-8") as f:
            f.write(text + "\n")


def show(df, n=20):
    """Log the same table that df.show(n, truncate=False) would print."""
    log(df._jdf.showString(n, 0, False))


def log_schema(df):
    log(df._jdf.schema().treeString())


@contextmanager
def timed(label):
    t0 = time.time()
    yield
    log(f"[TIMING] {label}: {time.time() - t0:.1f} s")


def log_plan(df, title):
    """Log df.explain("formatted") for the report."""
    import io
    import contextlib
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        df.explain("formatted")
    log(f"=== PLAN: {title} ===")
    log(buf.getvalue())


def benchmark(label, build_df, runs=3):
    """Run build_df().collect() several times; log each run and the median."""
    times, rows = [], None
    for _ in range(runs):
        t0 = time.time()
        rows = build_df().collect()
        times.append(time.time() - t0)
    median = sorted(times)[len(times) // 2]
    log(f"[BENCH] {label}: runs=" + ", ".join(f"{t:.1f}s" for t in times)
        + f" | median={median:.1f}s")
    return times, rows
