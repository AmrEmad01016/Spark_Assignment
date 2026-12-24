"""Step 6: compare Parquet compression codecs: write time, storage size, read time."""
from pyspark.sql import functions as F
from common import (HDFS, PARQUET, get_spark, init_log, log, timed, benchmark)

init_log("step6_compression")
spark = get_spark("03_compression")
spark.conf.set("spark.sql.shuffle.partitions", "8")

OUT = f"{HDFS}/lakehouse/parquet_codecs"
CODECS = ["uncompressed", "snappy", "gzip", "zstd"]


def hdfs_size_mb(path):
    """Size of a folder in HDFS (one copy, without replication), in MB."""
    jvm = spark._jvm
    p = jvm.org.apache.hadoop.fs.Path(path)
    fs = p.getFileSystem(spark._jsc.hadoopConfiguration())
    return fs.getContentSummary(p).getLength() / 1024 / 1024


def heavy_query(df):
    """Touches the large 'violations' text column, so decompression work shows up."""
    return df.groupBy("risk").agg(
        F.count("*").alias("inspections"),
        F.sum(F.length("violations")).alias("violation_chars"))


# same source data for every codec: the Parquet written in Step 4
source = spark.read.parquet(PARQUET)
log("source rows:", source.count())

results = []
for codec in CODECS:
    path = f"{OUT}/{codec}"
    t0 = __import__("time").time()
    (source.repartition("inspection_year")
           .write.mode("overwrite")
           .option("compression", codec)
           .partitionBy("inspection_year")
           .parquet(path))
    write_s = __import__("time").time() - t0
    size = hdfs_size_mb(path)
    times, rows = benchmark(f"heavy query | {codec}", lambda: heavy_query(spark.read.parquet(path)))
    results.append((codec, write_s, size, sorted(times)[1], rows))

base = next(r for r in results if r[0] == "uncompressed")
log("\n=== SUMMARY ===")
log(f"{'codec':14}{'write s':>9}{'size MB':>10}{'vs uncompr.':>13}{'read s (median)':>17}")
for codec, w, s, r, _ in results:
    log(f"{codec:14}{w:>9.1f}{s:>10.1f}{s / base[2] * 100:>12.0f}%{r:>17.1f}")

same = all([tuple(x) for x in rows_] == [tuple(x) for x in base[4]] for *_, rows_ in results)
log("Query results identical across codecs:", same)

spark.stop()
