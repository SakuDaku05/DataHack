"""SILVER audit - quarantine (what we rejected) and change log (what every accepted row did).

silver.quarantine  one row per rejected source row, with the reason(s) and the original record,
                   plus accounts whose customer never arrived within the grace period (silver.parent_wait)
silver.change_log  one row per accepted source row, classified against the previous row for the same key
                   in ARRIVAL order (batch, then line):
    NEW                first time this key is seen
    STALE              older last_updated than a row already received for the key (out-of-order)
    DUPLICATE          identical row repeated inside the same file
    UNCHANGED          identical to the previous row, in a later file (a harmless re-send)
    CONFLICT           same timestamp as the previous row but different content (later line wins)
    UPDATED_UNTRACKED  only a non-history column changed (the current row is updated in place)
    UPDATED            a history column changed (a new SCD version is opened)
Nothing is lost silently: every bronze row is either quarantined or classified here.
"""
from pyspark import pipelines as dp
from pyspark.sql import Window
from pyspark.sql import functions as F

CATALOG = spark.conf.get("catalog")


def silver(name):
    return f"{CATALOG}.silver.{name}"


# ---------------------------------------------------------------- quarantine
def _rejected(table, key_expr):
    df = spark.read.table(table).where("NOT is_valid")
    return df.select(
        F.col("source_entity").alias("entity"),
        F.col("_batch_date").alias("batch_date"),
        F.col("_source_file_name").alias("source_file"),
        F.col("_line_no").alias("line_no"),
        key_expr.alias("business_key"),
        F.concat_ws(", ", "dq_failed_rules").alias("quarantine_reason"),
        "dq_failed_rules",
        "raw_record",
    )


@dp.materialized_view(
    name=silver("quarantine"),
    comment="Every rejected source row from every entity, with the failed rules and the original record.",
    table_properties={"quality": "silver"},
)
def quarantine():
    expired = spark.read.table(silver("parent_wait")).where("state = 'EXPIRED'").select(
        F.lit("accounts").alias("entity"),
        F.col("first_seen_batch").alias("batch_date"),
        F.lit(None).cast("string").alias("source_file"),
        F.lit(None).cast("int").alias("line_no"),
        F.col("acc_id").alias("business_key"),
        F.lit("parent_missing_expired").alias("quarantine_reason"),
        F.array(F.lit("parent_missing_expired")).alias("dq_failed_rules"),
        F.to_json(F.struct("acc_id", "cust_id", "account_type", "first_seen_batch", "waited_batch_days", "grace_days")).alias("raw_record"),
    )
    return (
        _rejected(silver("customers_std"), F.col("cust_id"))
        .unionByName(_rejected(silver("accounts_std"), F.col("acc_id")))
        .unionByName(_rejected(silver("interest_std"), F.col("tariff").cast("string")))
        .unionByName(_rejected(silver("products"), F.col("prod_id")))
        .unionByName(_rejected(silver("eligibility_rules"), F.col("rule_id")))
        .unionByName(expired)
    )


# --------------------------------------------------------------- change log
def _classify(df, entity, key, ts, tracked_hash="tracked_hash"):
    """Classify each valid row against the previous row for the same key, in arrival order."""
    arrival = Window.partitionBy(key).orderBy("_batch_date", "_line_no")
    earlier = arrival.rowsBetween(Window.unboundedPreceding, -1)
    d = (
        df.withColumn("_ts", ts)
        .withColumn("_prev_record", F.lag("record_hash").over(arrival))
        .withColumn("_prev_tracked", F.lag(tracked_hash).over(arrival))
        .withColumn("_prev_ts", F.lag("_ts").over(arrival))
        .withColumn("_prev_batch", F.lag("_batch_date").over(arrival))
        .withColumn("_max_earlier_ts", F.max("_ts").over(earlier))
    )
    change_type = (
        F.when(F.col("_prev_record").isNull(), "NEW")
        .when(F.col("_max_earlier_ts") > F.col("_ts"), "STALE")
        .when(
            F.col("record_hash") == F.col("_prev_record"),
            F.when(F.col("_batch_date") == F.col("_prev_batch"), "DUPLICATE").otherwise("UNCHANGED"),
        )
        .when(F.col("_ts") == F.col("_prev_ts"), "CONFLICT")
        .when(F.col(tracked_hash) == F.col("_prev_tracked"), "UPDATED_UNTRACKED")
        .otherwise("UPDATED")
    )
    return d.select(
        F.lit(entity).alias("entity"),
        F.col("_batch_date").alias("batch_date"),
        F.col("_source_file_name").alias("source_file"),
        F.col("_line_no").alias("line_no"),
        F.col(key).cast("string").alias("business_key"),
        change_type.alias("change_type"),
    )


@dp.materialized_view(
    name=silver("change_log"),
    comment="Every accepted source row classified as NEW / UPDATED / UPDATED_UNTRACKED / UNCHANGED / DUPLICATE / CONFLICT / STALE.",
    table_properties={"quality": "silver"},
)
def change_log():
    customers = spark.read.table(silver("customers_std")).where("is_valid")
    accounts = spark.read.table(silver("accounts_std")).where("is_valid")
    interest = spark.read.table(silver("interest_std")).where("is_valid")
    return (
        _classify(customers, "customers", "cust_id", F.col("last_updated_ts"))
        .unionByName(_classify(accounts, "accounts", "acc_id", F.col("last_updated_ts")))
        .unionByName(_classify(interest, "interest", "tariff", F.col("_batch_date").cast("timestamp")))
    )
