"""SILVER - accounts: current, savings and loan accounts as one typed, validated, historised table.

The three bronze account tables share the same shape (savings adds maturity_date), so they are
unioned with an account_type column. Referential integrity is checked here: an account must point
at a customer that passed validation and at a product we know.

Customer check (A23): the earliest delivered file is the full baseline, so an account whose customer is
missing there can never be matched later: it is rejected at once. In a later (delta) file a missing
customer may simply not have arrived yet, so the account is KEPT with a warning, priced at the standard
rate, and tracked in silver.parent_wait until the customer arrives or the grace period ends.
"""
from pyspark import pipelines as dp
from pyspark.sql import functions as F
from utilities import dq

CATALOG = spark.conf.get("catalog")


def silver(name):
    return f"{CATALOG}.silver.{name}"


# (bronze table, account type, account-id prefix, source entity)
ACCOUNT_SOURCES = [
    ("bronze_current_accounts", "CURRENT", "CA", "current_accounts"),
    ("bronze_savings_accounts", "SAVINGS", "SA", "savings_accounts"),
    ("bronze_loan_accounts", "LOAN", "LN", "loan_accounts"),
]
ACCOUNT_TRACKED = ["cust_id", "prod_id", "open_date", "close_date", "maturity_date"]


def _typed(table, account_type, prefix, entity):
    b = spark.readStream.table(table)
    raw_cols = [c for c in b.columns if not c.startswith("_")]
    maturity = dq.date_col("maturity_date") if "maturity_date" in b.columns else F.lit(None).cast("date")
    return b.select(
        F.lit(entity).alias("source_entity"),
        F.lit(account_type).alias("account_type"),
        F.lit(prefix).alias("_expected_prefix"),
        F.upper(dq.blank_to_null("acc_id")).alias("acc_id"),
        F.upper(dq.blank_to_null("cust_id")).alias("cust_id"),
        F.upper(dq.blank_to_null("prod_id")).alias("prod_id"),
        dq.date_col("open_date").alias("open_date"),
        dq.date_col("close_date").alias("close_date"),
        maturity.alias("maturity_date"),
        dq.blank_to_null("close_date").alias("_raw_close"),
        (dq.blank_to_null("maturity_date") if "maturity_date" in b.columns else F.lit(None).cast("string")).alias("_raw_maturity"),
        dq.timestamp_col("last_updated").alias("last_updated_ts"),
        "_batch_date",
        "_source_file_name",
        "_line_no",
        "_ingest_ts",
        F.to_json(F.struct(*[F.col(c) for c in raw_cols])).alias("raw_record"),
    )


@dp.table(
    name=silver("accounts_std"),
    comment="Every bronze account row (current, savings, loan), typed and checked against customers and products.",
    table_properties={"quality": "silver"},
)
@dp.expect_all(
    {
        "acc_id_wellformed": "acc_id IS NOT NULL",
        "open_date_valid": "open_date IS NOT NULL",
        "customer_received_or_waiting": "customer_known OR array_contains(dq_warnings, 'customer_not_received_yet')",
        "product_exists": "product_known",
    }
)
def accounts_std():
    typed = None
    for table, account_type, prefix, entity in ACCOUNT_SOURCES:
        part = _typed(table, account_type, prefix, entity)
        typed = part if typed is None else typed.unionByName(part)

    # Stream-static joins: look the customer and the product up in the already-validated tables.
    known_customers = (
        spark.read.table(silver("customers_std")).where("is_valid").select(F.col("cust_id").alias("_k_cust")).distinct()
    )
    known_products = (
        spark.read.table(silver("products")).where("is_valid AND is_current").select(F.col("prod_id").alias("_k_prod")).distinct()
    )
    # The earliest file we have ingested is the baseline (a full snapshot: nobody can arrive after it).
    baseline = spark.read.table("bronze_bank_files").agg(F.min("_batch_date").alias("_baseline_date"))
    s = (
        typed.crossJoin(baseline)
        .join(known_customers, F.col("cust_id") == known_customers["_k_cust"], "left")
        .join(known_products, typed["prod_id"] == known_products["_k_prod"], "left")
        .withColumn("customer_known", F.col("_k_cust").isNotNull())
        .withColumn("product_known", F.col("_k_prod").isNotNull())
        .drop("_k_cust", "_k_prod")
    )

    hard = {
        "invalid_acc_id": ~F.coalesce(
            F.regexp_like(F.col("acc_id"), F.concat(F.lit("^"), F.col("_expected_prefix"), F.lit("[0-9]{6}$"))),
            F.lit(False),
        ),
        "missing_cust_id": F.col("cust_id").isNull(),
        "unknown_customer_in_baseline": F.col("cust_id").isNotNull()
        & ~F.col("customer_known")
        & (F.col("_batch_date") <= F.col("_baseline_date")),
        "unknown_product": ~F.col("product_known"),
        "invalid_or_missing_open_date": F.col("open_date").isNull(),
        "open_date_after_batch_date": F.col("open_date") > F.col("_batch_date"),
        "invalid_close_date": F.col("_raw_close").isNotNull() & F.col("close_date").isNull(),
        "close_date_after_batch_date": F.col("close_date") > F.col("_batch_date"),
        "close_before_open": F.col("close_date") < F.col("open_date"),
        "invalid_maturity_date": F.col("_raw_maturity").isNotNull() & F.col("maturity_date").isNull(),
        "maturity_before_open": F.col("maturity_date") < F.col("open_date"),
        "invalid_last_updated": F.col("last_updated_ts").isNull(),
    }
    soft = {
        "customer_not_received_yet": F.col("cust_id").isNotNull()
        & ~F.col("customer_known")
        & (F.col("_batch_date") > F.col("_baseline_date")),
        "closed_account_has_maturity_date": F.col("close_date").isNotNull() & F.col("maturity_date").isNotNull(),
        "product_type_does_not_match_account_type": F.col("prod_id").isNotNull()
        & (F.substring("prod_id", 2, 2) != F.col("_expected_prefix")),
    }
    s = dq.with_quality_flags(s, hard, soft)
    return (
        s.withColumn("record_hash", F.xxhash64("acc_id", "cust_id", "prod_id", "open_date", "close_date", "maturity_date"))
        .withColumn("tracked_hash", F.xxhash64(*ACCOUNT_TRACKED))
        .drop("_baseline_date")
    )


@dp.temporary_view()
def v_account_changes():
    return (
        spark.readStream.table(silver("accounts_std"))
        .filter("is_valid")
        .select(
            "acc_id",
            "account_type",
            *ACCOUNT_TRACKED,
            F.struct(
                F.col("last_updated_ts").alias("ts"),
                F.col("_batch_date").alias("batch_date"),
                F.col("_line_no").alias("line_no"),
            ).alias("_seq"),
        )
    )


dp.create_streaming_table(
    name=silver("accounts_scd2"),
    comment=(
        "Account history (SCD Type 2): product, owner and open/close/maturity dates over time. "
        "A closure or a corrected close date is a new version."
    ),
    table_properties={"quality": "silver"},
)
dp.create_auto_cdc_flow(
    target=silver("accounts_scd2"),
    source="v_account_changes",
    keys=["acc_id"],
    sequence_by="_seq",
    stored_as_scd_type=2,
    except_column_list=["_seq"],
    track_history_column_list=ACCOUNT_TRACKED,
)
