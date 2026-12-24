"""Step 7: Bronze Delta table = Parquet data as ingested, plus lineage metadata (no cleaning)."""
from delta.tables import DeltaTable
from pyspark.sql import functions as F
from common import HDFS, PARQUET, get_spark, init_log, log, show, log_schema, timed

BRONZE = f"{HDFS}/lakehouse/bronze/inspections"

init_log("step7_bronze")
spark = get_spark("04_bronze")

source = spark.read.parquet(PARQUET)
bronze_df = (source
             .withColumn("_ingested_at", F.current_timestamp())
             .withColumn("_source_file", F.input_file_name())
             .withColumn("_batch_id", F.lit("full_load")))

with timed("write Bronze Delta"):
    (bronze_df.write.format("delta").mode("overwrite")
              .partitionBy("inspection_year").save(BRONZE))

bronze = spark.read.format("delta").load(BRONZE)
log("=== Bronze schema ===")
log_schema(bronze)
log("bronze rows:", bronze.count())

log("=== Delta history ===")
show(DeltaTable.forPath(spark, BRONZE).history()
     .select("version", "timestamp", "operation", "operationParameters"), 5)

log("=== Sample rows ===")
show(bronze.select("inspection_id", "dba_name", "results", "inspection_year",
                   "_ingested_at", "_batch_id"), 5)
spark.stop()
