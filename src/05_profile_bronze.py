"""Step 8: profile the Bronze table to decide the Silver cleaning rules."""
from pyspark.sql import functions as F
from common import HDFS, get_spark, init_log, log, show

BRONZE = f"{HDFS}/lakehouse/bronze/inspections"
init_log("step8_profile_bronze")
spark = get_spark("05_profile_bronze")
b = spark.read.format("delta").load(BRONZE)
log("total rows:", b.count())

# 1. Duplicates
log("\n=== 1. DUPLICATES ===")
dup_ids = b.groupBy("inspection_id").count().filter("count > 1")
log("inspection_ids that appear more than once:", dup_ids.count())
show(dup_ids.orderBy(F.desc("count")), 5)
meta = ["_ingested_at", "_source_file", "_batch_id"]
log("rows left after removing exact duplicate rows:", b.drop(*meta).distinct().count())

# 2. Inconsistent text values
log("\n=== 2. CITY / STATE ===")
log("city distinct raw:", b.select("city").distinct().count(),
    "| distinct after upper+trim:", b.select(F.upper(F.trim("city"))).distinct().count())
show(b.groupBy("city").count().orderBy(F.desc("count")), 12)
show(b.groupBy("state").count().orderBy(F.desc("count")), 8)

log("\n=== 3. ZIP AND COORDINATES ===")
bad_zip = b.filter(F.col("zip").isNotNull() & ~F.col("zip").rlike(r"^\d{5}$"))
log("zip values that are not 5 digits:", bad_zip.count())
show(bad_zip.groupBy("zip").count().orderBy(F.desc("count")), 8)
outside = (F.col("latitude").isNotNull()
           & (~F.col("latitude").between(41.6, 42.1) | ~F.col("longitude").between(-88.0, -87.4)))
log("coordinates outside the Chicago area box:", b.filter(outside).count())
show(b.filter(outside).select("inspection_id", "city", "latitude", "longitude"), 5)

log("\n=== 4. WHITESPACE AND CASE ===")
for c in ["dba_name", "aka_name", "address", "facility_type"]:
    n = b.filter(F.col(c).isNotNull() & (F.col(c) != F.trim(F.col(c)))).count()
    log(f"{c}: values with leading/trailing spaces = {n}")
log("facility_type distinct raw:", b.select("facility_type").distinct().count(),
    "| distinct after lower+trim:", b.select(F.lower(F.trim("facility_type"))).distinct().count())
show(b.groupBy("facility_type").count().orderBy(F.desc("count")), 15)
show(b.groupBy("inspection_type").count().orderBy(F.desc("count")), 12)

log("\n=== 5. VIOLATIONS TEXT ===")
v = b.filter(F.col("violations").isNotNull())
log("rows with violations text:", v.count())
log("violations text NOT starting with a number:",
    v.filter(~F.col("violations").rlike(r"^\s*\d+\.")).count())
n_viol = F.size(F.split("violations", r"\s*\|\s*"))
show(v.groupBy(n_viol.alias("violations_per_inspection")).count()
      .orderBy("violations_per_inspection"), 40)

log("\n=== 6. RESULTS vs VIOLATIONS ===")
show(b.groupBy("results", F.col("violations").isNull().alias("no_violation_text"))
      .count().orderBy("results", "no_violation_text"), 20)

spark.stop()
