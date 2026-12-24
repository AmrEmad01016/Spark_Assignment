"""Step 10b: check whether violation codes keep the same meaning over time."""
from pyspark.sql import functions as F
from common import HDFS, get_spark, init_log, log, show

init_log("step10b_violation_code_check")
spark = get_spark("08_check_violation_codes")
v = spark.read.format("delta").load(f"{HDFS}/lakehouse/silver/violations")

titles = (v.groupBy("violation_code", "violation_title")
            .agg(F.count("*").alias("n"),
                 F.min("inspection_date").alias("first_seen"),
                 F.max("inspection_date").alias("last_seen")))
per_code = titles.groupBy("violation_code").agg(F.count("*").alias("distinct_titles"))
log("codes in total:", per_code.count(),
    "| codes with more than one distinct title:", per_code.filter("distinct_titles > 1").count())

log("\n=== Titles (n >= 100) for codes 32, 33, 34, 38, 55 ===")
show(titles.filter(F.col("violation_code").isin(32, 33, 34, 38, 55) & (F.col("n") >= 100))
           .orderBy("violation_code", "first_seen"), 40)

log("\n=== Violations per month around the suspected change (code 34) ===")
show(v.filter(F.col("violation_code") == 34)
      .groupBy(F.date_format("inspection_date", "yyyy-MM").alias("month"))
      .agg(F.count("*").alias("n"), F.countDistinct("violation_title").alias("distinct_titles"))
      .filter("month between '2018-03' and '2018-10'").orderBy("month"), 12)
spark.stop()
