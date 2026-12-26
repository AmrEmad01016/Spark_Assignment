"""Step 11: Delta Lake operations on a demo table: APPEND, constraints, MERGE, time travel, schema evolution, history."""
from delta.tables import DeltaTable
from pyspark.sql import functions as F
from common import HDFS, get_spark, init_log, log, show

SILVER = f"{HDFS}/lakehouse/silver/inspections"
DEMO = f"{HDFS}/lakehouse/demo/inspections_ops"

init_log("step11_delta_operations")
spark = get_spark("09_delta_operations")
spark.conf.set("spark.sql.shuffle.partitions", "8")

# start clean so the script can be re-run
jp = spark._jvm.org.apache.hadoop.fs.Path(DEMO)
jp.getFileSystem(spark._jsc.hadoopConfiguration()).delete(jp, True)

silver = spark.read.format("delta").load(SILVER)


def version():
    return DeltaTable.forPath(spark, DEMO).history(1).collect()[0]["version"]


def rows_at(v=None):
    r = spark.read.format("delta")
    if v is not None:
        r = r.option("versionAsOf", v)
    return r.load(DEMO).count()


# ---------------- A. CREATE ----------------
log("=== A. CREATE (initial load: 2026 inspections before 2026-10-01) ===")
base = silver.filter((F.col("inspection_year") == 2026)
                     & (F.col("inspection_date") < F.lit("2026-10-01").cast("date")))
base.write.format("delta").partitionBy("inspection_year").save(DEMO)
v_create, n0 = version(), rows_at()
log(f"version {v_create}: {n0:,} rows")

# ---------------- B. APPEND ----------------
log("\n=== B. APPEND (2026 inspections from 2026-10-01 onwards) ===")
late = silver.filter((F.col("inspection_year") == 2026)
                     & (F.col("inspection_date") >= F.lit("2026-10-01").cast("date")))
n_late = late.count()
late.write.format("delta").mode("append").save(DEMO)
v_append, n1 = version(), rows_at()
log(f"appended {n_late:,} rows; version {v_append}: {n1:,} rows (= {n0:,} + {n_late:,}: {n1 == n0 + n_late})")

# ---------------- C. CONSTRAINTS ----------------
log("\n=== C. CHECK CONSTRAINTS ===")
spark.sql(f"ALTER TABLE delta.`{DEMO}` ADD CONSTRAINT valid_results CHECK "
          "(results IN ('Pass','Pass w/ Conditions','Fail','Out of Business','No Entry','Not Ready','Business Not Located'))")
spark.sql(f"ALTER TABLE delta.`{DEMO}` ADD CONSTRAINT valid_date CHECK (inspection_date >= DATE'2010-01-01')")
show(spark.sql(f"DESCRIBE DETAIL delta.`{DEMO}`").select("properties"), 1)

bad = (base.limit(1).withColumn("inspection_id", F.lit(999999999).cast("long"))
           .withColumn("results", F.lit("Unknown")))
log("Appending a row with results = 'Unknown' ...")
try:
    bad.write.format("delta").mode("append").save(DEMO)
    log("UNEXPECTED: the bad row was accepted")
except Exception as e:
    log("REJECTED as expected:", type(e).__name__)
    log(str(e)[:700])
log(f"rows after the rejected append: {rows_at():,} (unchanged: {rows_at() == n1})")

# ---------------- D. MERGE ----------------
log("\n=== D. MERGE (upsert) ===")
cur = spark.read.format("delta").load(DEMO)
fixes = (cur.filter(F.col("facility_type").isNull()).orderBy("inspection_id").limit(100)
            .withColumn("facility_type", F.lit("Restaurant"))
            .withColumn("facility_group", F.lit("Restaurant")))
new_rows = (silver.filter(F.col("inspection_date").between("2025-12-01", "2025-12-31"))
                  .orderBy("inspection_id").limit(100))
rid = fixes.select("inspection_id").first()[0]
n_fix, n_new = fixes.count(), new_rows.count()
nulls_before = cur.filter(F.col("facility_type").isNull()).count()
v_before_merge, n2 = version(), rows_at()
log(f"merge source: {n_fix} corrections for existing rows + {n_new} new rows")

(DeltaTable.forPath(spark, DEMO).alias("t")
    .merge(fixes.unionByName(new_rows).alias("s"),
           "t.inspection_id = s.inspection_id AND t.inspection_year = s.inspection_year")
    .whenMatchedUpdate(set={"facility_type": "s.facility_type", "facility_group": "s.facility_group"})
    .whenNotMatchedInsertAll()
    .execute())
v_merge, n3 = version(), rows_at()
m = DeltaTable.forPath(spark, DEMO).history().filter(F.col("version") == v_merge).collect()[0]["operationMetrics"]
log(f"MERGE metrics: updated={m.get('numTargetRowsUpdated')} inserted={m.get('numTargetRowsInserted')} "
    f"copied={m.get('numTargetRowsCopied')}")
log(f"rows: {n2:,} -> {n3:,} (+{n3 - n2}); null facility_type: {nulls_before} -> "
    f"{spark.read.format('delta').load(DEMO).filter(F.col('facility_type').isNull()).count()}")

# ---------------- E. TIME TRAVEL ----------------
log("\n=== E. TIME TRAVEL ===")
hist = DeltaTable.forPath(spark, DEMO).history().select("version", "timestamp", "operation").orderBy("version").collect()
for r in hist:
    log(f"version {r['version']:>2} {r['operation']:<16} rows = {rows_at(r['version']):,}")


def facility_at(v):
    return (spark.read.format("delta").option("versionAsOf", v).load(DEMO)
                 .filter(F.col("inspection_id") == rid)
                 .select("inspection_id", "dba_name", "facility_type", "facility_group"))


log(f"record {rid} BEFORE the merge (version {v_before_merge}):")
show(facility_at(v_before_merge))
log(f"record {rid} AFTER the merge (version {v_merge}):")
show(facility_at(v_merge))
ts = [r["timestamp"] for r in hist if r["version"] == v_append][0]
n_ts = (spark.read.format("delta").option("timestampAsOf", str(ts)[:23]).load(DEMO).count())
log(f"timestampAsOf {str(ts)[:23]} (the APPEND commit) -> {n_ts:,} rows (equals version {v_append}: {n_ts == n1})")

# ---------------- F. SCHEMA EVOLUTION ----------------
log("\n=== F. SCHEMA EVOLUTION ===")
cols_before = spark.read.format("delta").load(DEMO).columns
extra = (silver.filter(F.col("inspection_date").between("2025-11-01", "2025-11-30"))
               .orderBy("inspection_id").limit(50)
               .withColumn("data_source", F.lit("manual_review_feed")))
log("Appending rows with a NEW column (data_source) without mergeSchema ...")
try:
    extra.write.format("delta").mode("append").save(DEMO)
    log("UNEXPECTED: accepted")
except Exception as e:
    log("REJECTED as expected:", type(e).__name__)
    log(str(e)[:400])
extra.write.format("delta").mode("append").option("mergeSchema", "true").save(DEMO)
after = spark.read.format("delta").load(DEMO)
log("columns added by schema evolution:", sorted(set(after.columns) - set(cols_before)))
log(f"rows: {after.count():,} | with data_source: {after.filter(F.col('data_source').isNotNull()).count()}"
    f" | old rows (data_source is null): {after.filter(F.col('data_source').isNull()).count():,}")

# ---------------- G. HISTORY ----------------
log("\n=== G. TABLE HISTORY ===")
show(DeltaTable.forPath(spark, DEMO).history()
     .select("version", "timestamp", "operation",
             F.col("operationParameters")["mode"].alias("mode"),
             F.col("operationParameters")["name"].alias("constraint"),
             F.col("operationMetrics")["numOutputRows"].alias("out_rows"),
             F.col("operationMetrics")["numTargetRowsInserted"].alias("merge_ins"),
             F.col("operationMetrics")["numTargetRowsUpdated"].alias("merge_upd"))
     .orderBy("version"), 20)
show(spark.sql(f"DESCRIBE DETAIL delta.`{DEMO}`")
     .select("numFiles", "sizeInBytes", "partitionColumns", "minReaderVersion", "minWriterVersion"), 1)

spark.stop()
