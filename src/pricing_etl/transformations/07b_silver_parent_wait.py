"""SILVER - accounts that arrived before their customer (the "early-arriving child" case, A23).

silver.parent_wait has one row per account that was received while its customer was not yet known:
    PENDING                waiting for the customer; still inside the grace period (priced at the standard rate)
    EXPIRED                no customer arrived within the grace period; raised as an alert and shown as quarantined
    RESOLVED_LATE_PARENT   the customer arrived later; nothing more to do (kept for the record)

The clock is counted in batch dates (the date in each file name), not wall-clock days, so replaying the
same files always gives the same answer. The grace period is the pipeline setting parent_grace_days.
Accounts missing their customer in the baseline file never get here: they are rejected immediately.
"""
from pyspark import pipelines as dp
from pyspark.sql import functions as F

CATALOG = spark.conf.get("catalog")
GRACE_DAYS = int(spark.conf.get("parent_grace_days", "3"))


def silver(name):
    return f"{CATALOG}.silver.{name}"


@dp.materialized_view(
    name=silver("parent_wait"),
    comment="Accounts received before their customer: PENDING, EXPIRED or RESOLVED_LATE_PARENT, with how long they have waited (in batch dates).",
    table_properties={"quality": "silver"},
)
def parent_wait():
    first_seen = (
        spark.read.table(silver("accounts_std"))
        .where("is_valid AND array_contains(dq_warnings, 'customer_not_received_yet')")
        .groupBy("acc_id", "cust_id", "account_type")
        .agg(F.min("_batch_date").alias("first_seen_batch"))
    )
    customers = spark.read.table(silver("customers_scd2")).select(
        F.col("cust_id").alias("_c"), F.to_date(F.col("__START_AT.batch_date")).alias("customer_arrived_batch")
    ).groupBy("_c").agg(F.min("customer_arrived_batch").alias("customer_arrived_batch"))
    latest = spark.read.table("bronze_bank_files").agg(F.max("_batch_date").alias("latest_batch"))
    j = first_seen.crossJoin(latest).join(customers, first_seen["cust_id"] == customers["_c"], "left")
    waited = F.datediff(F.col("latest_batch"), F.col("first_seen_batch"))
    return j.select(
        "acc_id",
        "cust_id",
        "account_type",
        "first_seen_batch",
        "customer_arrived_batch",
        waited.alias("waited_batch_days"),
        F.lit(GRACE_DAYS).alias("grace_days"),
        F.when(F.col("customer_arrived_batch").isNotNull(), "RESOLVED_LATE_PARENT")
        .when(waited >= GRACE_DAYS, "EXPIRED")
        .otherwise("PENDING")
        .alias("state"),
    )
