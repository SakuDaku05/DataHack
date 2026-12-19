"""CONTROLS - reconciliation. Proves nothing was lost or invented between layers.

gold.recon_daily   counts per entity and batch: bronze rows = silver rows = valid + quarantined
gold.recon_checks  named pass/fail checks. The ones marked expect_or_fail stop the pipeline update, because a
                   mismatch there means the numbers must not be published.
"""
from pyspark import pipelines as dp
from pyspark.sql import functions as F

CATALOG = spark.conf.get("catalog")


def silver(name):
    return f"{CATALOG}.silver.{name}"


def gold(name):
    return f"{CATALOG}.gold.{name}"


ENTITIES = [
    # entity, bronze table, silver standardised table (None = the silver table is the checked one)
    ("customers", "bronze_customers", silver("customers_std")),
    ("current_accounts", "bronze_current_accounts", None),
    ("savings_accounts", "bronze_savings_accounts", None),
    ("loan_accounts", "bronze_loan_accounts", None),
    ("interest", "bronze_interest", silver("interest_std")),
    ("products", "bronze_products", silver("products")),
    ("eligibility", "bronze_eligibility", silver("eligibility_rules")),
]


@dp.materialized_view(
    name=gold("recon_daily"),
    comment="Row counts by entity and batch: bronze rows, silver rows, valid rows and quarantined rows. Silver must equal bronze.",
    table_properties={"quality": "gold"},
)
def recon_daily():
    bronze_counts = None
    for entity, table, _ in ENTITIES:
        c = spark.read.table(table).groupBy(F.col("_batch_date").alias("batch_date")).agg(F.count("*").alias("bronze_rows"))
        c = c.withColumn("entity", F.lit(entity))
        bronze_counts = c if bronze_counts is None else bronze_counts.unionByName(c)

    accounts = spark.read.table(silver("accounts_std"))
    parts = []
    for entity, _, silver_table in ENTITIES:
        if entity.endswith("_accounts"):
            src = accounts.where(F.col("source_entity") == entity)
        else:
            src = spark.read.table(silver_table)
        parts.append(
            src.groupBy(F.col("_batch_date").alias("batch_date")).agg(
                F.count("*").alias("silver_rows"),
                F.sum(F.when(F.col("is_valid"), 1).otherwise(0)).alias("valid_rows"),
                F.sum(F.when(~F.col("is_valid"), 1).otherwise(0)).alias("quarantined_rows"),
            ).withColumn("entity", F.lit(entity))
        )
    silver_counts = parts[0]
    for p in parts[1:]:
        silver_counts = silver_counts.unionByName(p)

    return (
        bronze_counts.join(silver_counts, ["entity", "batch_date"], "full_outer")
        .select(
            "entity",
            "batch_date",
            F.coalesce("bronze_rows", F.lit(0)).alias("bronze_rows"),
            F.coalesce("silver_rows", F.lit(0)).alias("silver_rows"),
            F.coalesce("valid_rows", F.lit(0)).alias("valid_rows"),
            F.coalesce("quarantined_rows", F.lit(0)).alias("quarantined_rows"),
        )
        .withColumn("rows_reconcile", (F.col("bronze_rows") == F.col("silver_rows")) & (F.col("silver_rows") == F.col("valid_rows") + F.col("quarantined_rows")))
    )


def _overlaps(df, key, field):
    """Count version pairs for the same key whose time ranges overlap (zero-length versions never overlap)."""
    far = F.lit("9999-12-31").cast("timestamp") if field == "ts" else F.lit("9999-12-31").cast("date")
    a = df.select(F.col(key).alias("k"), F.col(f"__START_AT.{field}").alias("s1"), F.coalesce(F.col(f"__END_AT.{field}"), far).alias("e1"),
                  F.col("__START_AT").alias("id1"))
    b = df.select(F.col(key).alias("k"), F.col(f"__START_AT.{field}").alias("s2"), F.coalesce(F.col(f"__END_AT.{field}"), far).alias("e2"),
                  F.col("__START_AT").alias("id2"))
    return (
        a.join(b, "k")
        .where((F.col("id1") != F.col("id2")) & (F.col("s1") < F.col("e2")) & (F.col("s2") < F.col("e1")))
        .agg(F.count("*").alias("n"))
    )


def _check(name, severity, detail, df, expected=0.0):
    """One row per check. `df` is a single-row frame with a column `actual`."""
    return df.select(
        F.lit(name).alias("check_name"),
        F.lit(severity).alias("severity"),
        F.lit(expected).cast("double").alias("expected"),
        F.coalesce(F.col("actual"), F.lit(0)).cast("double").alias("actual"),
        F.lit(detail).alias("detail"),
    )


@dp.materialized_view(
    name=gold("recon_checks"),
    comment="Named reconciliation checks with expected vs actual and a pass flag. FAIL-severity checks stop the update.",
    table_properties={"quality": "gold"},
)
@dp.expect_or_fail("fail_checks_pass", "severity <> 'FAIL' OR passed")
@dp.expect("warn_checks_pass", "severity <> 'WARN' OR passed")
def recon_checks():
    recon = spark.read.table(gold("recon_daily"))
    control = spark.read.table("bronze_file_control")
    schema = spark.read.table("bronze_schema_check")
    customers = spark.read.table(silver("customers_std")).where("is_valid")
    cust_hist = spark.read.table(silver("customers_scd2"))
    accts = spark.read.table(silver("accounts_std")).where("is_valid")
    acct_hist = spark.read.table(silver("accounts_scd2"))
    fact = spark.read.table(gold("fact_daily_pricing"))
    rates = spark.read.table(silver("interest_std")).where("is_valid")
    n = lambda cond: F.sum(F.when(cond, 1).otherwise(0)).alias("actual")  # noqa: E731

    conflicting_rates = (
        rates.groupBy("_batch_date", "tariff").agg(F.countDistinct("interest_rate").alias("d")).agg(n(F.col("d") > 1))
    )
    checks = [
        _check("bronze_equals_silver_rows", "FAIL",
               "Every bronze row is either valid or quarantined in silver, per entity and batch (nothing lost or invented).",
               recon.agg(n(~F.col("rows_reconcile")))),
        _check("trailer_counts_match_rows", "FAIL",
               "Rows read from each file section equal the count the file's own trailer declares.",
               control.agg(n(~F.col("rows_match")))),
        _check("required_columns_present", "FAIL",
               "No expected column is missing from any file header (a missing or renamed column would otherwise become silent NULLs).",
               schema.agg(F.sum(F.size("missing_columns")).alias("actual"))),
        _check("no_unexpected_columns", "WARN",
               "Header columns we did not expect (a new column arrived; it is kept in _unmapped_columns, not dropped).",
               schema.agg(F.sum(F.size("unexpected_columns")).alias("actual"))),
        _check("customer_current_versions_equal_valid_keys", "FAIL",
               "One current SCD2 version per distinct valid customer id.",
               customers.agg(F.countDistinct("cust_id").alias("e")).crossJoin(
                   cust_hist.where("__END_AT IS NULL").agg(F.count("*").alias("c"))
               ).select((F.col("c") - F.col("e")).alias("actual"))),
        _check("account_current_versions_equal_valid_keys", "FAIL",
               "One current SCD2 version per distinct valid account id.",
               accts.agg(F.countDistinct("acc_id").alias("e")).crossJoin(
                   acct_hist.where("__END_AT IS NULL").agg(F.count("*").alias("c"))
               ).select((F.col("c") - F.col("e")).alias("actual"))),
        _check("dimension_surrogate_keys_unique", "FAIL",
               "Surrogate keys of dim_customer, dim_account and dim_tariff are unique (a clash would make a fact join fan out).",
               spark.read.table(gold("dim_customer")).agg((F.count("*") - F.countDistinct("customer_key")).alias("a"))
               .crossJoin(spark.read.table(gold("dim_account")).agg((F.count("*") - F.countDistinct("account_key")).alias("b")))
               .crossJoin(spark.read.table(gold("dim_tariff")).agg((F.count("*") - F.countDistinct("tariff_key")).alias("c")))
               .select((F.col("a") + F.col("b") + F.col("c")).alias("actual"))),
        _check("scd_versions_do_not_overlap", "FAIL",
               "No two versions of the same customer, account or tariff are in force at the same time.",
               _overlaps(cust_hist, "cust_id", "ts").unionByName(_overlaps(acct_hist, "acc_id", "ts"))
               .unionByName(_overlaps(spark.read.table(silver("interest_rates_scd2")), "tariff", "batch_date"))
               .agg(F.sum("n").alias("actual"))),
        _check("no_equal_priority_rules", "WARN",
               "Two in-force rules with the same priority would make the winner ambiguous (the tie-break is the lowest rule id).",
               spark.read.table(silver("eligibility_rules")).where("is_valid AND is_current")
               .groupBy("priority").agg(F.count("*").alias("c")).agg(n(F.col("c") > 1))),
        _check("accounts_waiting_for_customer_expired", "WARN",
               "Accounts whose customer did not arrive within the grace period (also raised as a job alert).",
               spark.read.table(silver("parent_wait")).agg(n(F.col("state") == "EXPIRED"))),
        _check("pricing_rows_unique_per_date_and_account", "FAIL",
               "No account is priced twice on a date.",
               fact.agg((F.count("*") - F.countDistinct("as_of_date", "acc_id")).alias("actual"))),
        _check("every_priced_account_has_a_customer_version", "WARN",
               "Accounts with no customer version current on the date (should be none after the orphan check).",
               fact.agg(n(F.col("pricing_status") == "NO_CUSTOMER_VERSION"))),
        _check("unpriced_rows", "WARN",
               "Accounts for which no rate could be found on a date (listed, never silently dropped).",
               fact.agg(n(F.col("applied_rate").isNull()))),
        _check("no_conflicting_valid_rates_in_a_batch", "WARN",
               "A tariff with two different valid rates in the same batch would make the rate ambiguous.",
               conflicting_rates),
    ]
    out = checks[0]
    for c in checks[1:]:
        out = out.unionByName(c)
    return out.withColumn("passed", F.col("actual") == F.col("expected"))
