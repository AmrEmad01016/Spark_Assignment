param([Parameter(Mandatory=$true)][string]$Script)
# Runs a script from src/ on the Spark cluster, with Delta Lake enabled.
docker exec spark-master /opt/spark/bin/spark-submit `
  --master spark://spark-master:7077 `
  --conf spark.executor.memory=512m --conf spark.cores.max=2 `
  --packages io.delta:delta-spark_2.12:3.2.1 `
  --conf spark.jars.ivy=/project/.ivy2 `
  --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension `
  --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog `
  "/project/src/$Script"
