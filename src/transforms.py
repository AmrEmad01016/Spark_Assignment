"""Reusable Silver transformations (the same rules as 06_silver.py) for the incremental pipeline."""
from pyspark.sql import functions as F

VALID_RESULTS = ["Pass", "Pass w/ Conditions", "Fail", "Out of Business",
                 "No Entry", "Not Ready", "Business Not Located"]

SILVER_COLS = ["inspection_id", "dba_name", "aka_name", "license_no", "facility_type", "facility_group",
               "risk", "risk_level", "address", "city", "state", "zip", "latitude", "longitude",
               "inspection_date", "inspection_year", "inspection_type", "results", "outcome_category",
               "violations", "violation_count", "violation_codes", "dq_flags", "_batch_id", "_ingested_at"]


def parse_items(col):
    """Split the violations text into one string per violation."""
    return F.coalesce(F.split(F.trim(col), r"\s*\|\s*(?=\d+\.\s)"),
                      F.array().cast("array<string>"))


def empty_to_null(c):
    return F.when(F.length(c) == 0, F.lit(None).cast("string")).otherwise(c)


def standardise(b):
    city_up = F.upper(F.trim("city"))
    ft = F.lower(F.coalesce(F.col("facility_type"), F.lit("")))
    return (b
        .withColumn("dba_name", F.trim("dba_name"))
        .withColumn("aka_name", F.trim("aka_name"))
        .withColumn("address", F.regexp_replace(F.trim("address"), r"\s+", " "))
        .withColumn("city", F.when(city_up.rlike(r"^(C+HICAGO)+$"), F.lit("CHICAGO")).otherwise(city_up))
        .withColumn("state", F.upper(F.trim("state")))
        .withColumn("results", F.trim("results"))
        .withColumn("inspection_type", F.coalesce(F.trim("inspection_type"), F.lit("Unknown")))
        .withColumn("facility_type", F.initcap(F.lower(F.trim("facility_type"))))
        .withColumn("facility_group",
            F.when(ft == "", "Unknown")
             .when(ft.contains("restaurant"), "Restaurant")
             .when(ft.contains("grocery"), "Grocery Store")
             .when(ft.contains("daycare") | ft.contains("children"), "Daycare / Children's Services")
             .when(ft.contains("school"), "School")
             .when(ft.contains("bakery"), "Bakery")
             .when(ft.contains("long term") | ft.contains("hospital"), "Healthcare / Long-term care")
             .when(ft.contains("catering"), "Catering")
             .when(ft.contains("liquor") | ft.contains("tavern"), "Liquor / Tavern")
             .when(ft.contains("mobile"), "Mobile Food")
             .otherwise("Other"))
        .withColumn("risk_level",
            F.when(F.col("risk").startswith("Risk 1"), "High")
             .when(F.col("risk").startswith("Risk 2"), "Medium")
             .when(F.col("risk").startswith("Risk 3"), "Low")
             .otherwise("Unknown"))
        .withColumn("outcome_category",
            F.when(F.col("results") == "Pass", "Pass")
             .when(F.col("results") == "Pass w/ Conditions", "Pass with Conditions")
             .when(F.col("results") == "Fail", "Fail")
             .otherwise("Not Completed"))
        .withColumn("violation_count", F.size(parse_items(F.col("violations"))))
        .withColumn("violation_codes",
            F.transform(parse_items(F.col("violations")),
                        lambda x: F.regexp_extract(x, r"^\s*(\d+)\.", 1).cast("int"))))


def add_dq(df):
    """Add reject_reasons (hard errors -> quarantine) and dq_flags (warnings, row is kept)."""
    error_rules = {
        "invalid_inspection_id": F.col("inspection_id").isNull() | (F.col("inspection_id") <= 0),
        "invalid_inspection_date": (F.col("inspection_date").isNull()
                                    | (F.col("inspection_date") < F.lit("2010-01-01").cast("date"))
                                    | (F.col("inspection_date") > F.current_date())),
        "invalid_results": F.col("results").isNull() | ~F.col("results").isin(VALID_RESULTS),
        "missing_dba_name": F.col("dba_name").isNull() | (F.col("dba_name") == ""),
    }
    warn_rules = {
        "fail_without_violations": (F.col("results") == "Fail") & (F.col("violation_count") == 0),
        "conditions_without_violations": (F.col("results") == "Pass w/ Conditions") & (F.col("violation_count") == 0),
        "state_outside_il": F.col("state").isNotNull() & (F.col("state") != "IL"),
        "missing_coordinates": F.col("latitude").isNull() | F.col("longitude").isNull(),
        "risk_not_classified": F.col("risk_level") == "Unknown",
        "missing_facility_type": F.col("facility_type").isNull(),
    }
    return (df
        .withColumn("reject_reasons", F.filter(F.array(*[F.when(c, F.lit(n)) for n, c in error_rules.items()]),
                                               lambda x: x.isNotNull()))
        .withColumn("dq_flags", F.filter(F.array(*[F.when(c, F.lit(n)) for n, c in warn_rules.items()]),
                                         lambda x: x.isNotNull())))


def violations_from(s):
    """One row per violation, with the code era (the codes were renumbered in July 2018)."""
    return (s.filter("violation_count > 0")
        .select("inspection_id", "inspection_date", "inspection_year",
                F.posexplode(parse_items(F.col("violations"))).alias("pos", "item"))
        .select("inspection_id", "inspection_date", "inspection_year",
                (F.col("pos") + 1).alias("violation_seq"),
                F.when(F.col("inspection_date") < F.lit("2018-07-01").cast("date"), "before_2018_07")
                 .otherwise("from_2018_07").alias("code_era"),
                F.regexp_extract("item", r"^\s*(\d+)\.", 1).cast("int").alias("violation_code"),
                empty_to_null(F.trim(F.regexp_extract("item", r"(?s)^\s*\d+\.\s*(.*?)(?:\s+-\s+Comments:|$)", 1)))
                    .alias("violation_title"),
                empty_to_null(F.trim(F.regexp_extract("item", r"(?s)Comments:\s*(.*)$", 1)))
                    .alias("violation_comment")))


def monthly_outcomes(s):
    """Gold: monthly outcome counts and failure rate (same definition as 07_gold.py)."""
    oc = F.col("outcome_category")
    completed = oc.isin("Pass", "Pass with Conditions", "Fail")
    return (s.withColumn("month", F.month("inspection_date"))
        .groupBy("inspection_year", "month")
        .agg(F.count("*").alias("inspections"),
             F.sum(completed.cast("int")).alias("completed"),
             F.sum((oc == "Pass").cast("int")).alias("pass"),
             F.sum((oc == "Pass with Conditions").cast("int")).alias("pass_with_conditions"),
             F.sum((oc == "Fail").cast("int")).alias("fail"),
             F.sum((oc == "Not Completed").cast("int")).alias("not_completed"),
             F.round(F.avg(F.when(completed, F.col("violation_count"))), 2).alias("avg_violations"))
        .withColumn("failure_rate_pct", F.round(100 * F.col("fail") / F.col("completed"), 2)))
