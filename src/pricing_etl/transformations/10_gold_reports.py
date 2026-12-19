"""GOLD - the five reports the brief asks for. Columns follow section 5 of the brief.

Rates are percentages (1.0 = 1.0%). The data has no balances (A09), so money figures use an assumed
balance per account from the pipeline configuration and say so. Daily cost uses the brief's formula:
    daily balance x (preferential annual rate - standard annual rate) / (100 x 365)
"""
from pyspark import pipelines as dp
from pyspark.sql import Window
from pyspark.sql import functions as F

CATALOG = spark.conf.get("catalog")
ASSUMED_BALANCE = float(spark.conf.get("assumed_balance", "100000"))
RULES_APPLY_TO_LOANS = spark.conf.get("rules_apply_to_loans", "false").lower() == "true"


def silver(name):
    return f"{CATALOG}.silver.{name}"


def gold(name):
    return f"{CATALOG}.gold.{name}"


def _fact():
    return spark.read.table(gold("fact_daily_pricing"))


# ------------------------------------------------------------------ 1. daily savings pricing
@dp.materialized_view(
    name=gold("report_daily_savings_pricing"),
    comment=(
        "Report 1: one row per as-of date and active savings account with the customer, product, default tariff, "
        "applied tariff and effective interest rate, plus the winning rule and why."
    ),
    table_properties={"quality": "gold"},
)
def report_daily_savings_pricing():
    return _fact().where("account_type = 'SAVINGS'").select(
        "as_of_date",
        "as_of_type",
        "cust_id",
        "acc_id",
        "prod_id",
        "product_name",
        "default_tariff",
        "default_rate",
        "applied_tariff",
        F.col("applied_rate").alias("effective_interest_rate"),
        "rate_difference",
        "winning_rule_id",
        "pricing_status",
    )


# ------------------------------------------------------------------ 2. daily loan interest
@dp.materialized_view(
    name=gold("report_daily_loan_interest"),
    comment=(
        "Report 2: one row per as-of date and active loan with the customer, product, tariff and effective interest rate. "
        "loan_policy states how loans are priced (A10)."
    ),
    table_properties={"quality": "gold"},
)
def report_daily_loan_interest():
    policy = (
        "Preferential rules also apply to loans"
        if RULES_APPLY_TO_LOANS
        else "Loans use the product default tariff; preferential rules are not applied"
    )
    return _fact().where("account_type = 'LOAN'").select(
        "as_of_date",
        "as_of_type",
        "cust_id",
        "acc_id",
        "prod_id",
        "product_name",
        F.col("applied_tariff").alias("tariff"),
        F.col("applied_rate").alias("effective_interest_rate"),
        F.round(F.lit(ASSUMED_BALANCE) * F.col("applied_rate") / (100 * 365), 2).alias("daily_interest_at_assumed_balance"),
        "pricing_status",
        F.lit(policy).alias("loan_policy"),
    )


# ------------------------------------------------------------------ 3. customer acquisition (30 days)
@dp.materialized_view(
    name=gold("report_customer_acquisition"),
    comment=(
        "Report 3: for every calendar day, new customers, a rolling 30-day total, new savings customers and new "
        "multi-product customers. Onboarding date = the customer's earliest account open date (A20)."
    ),
    table_properties={"quality": "gold"},
)
def report_customer_acquisition():
    accts = spark.read.table(silver("accounts_scd2")).where("__END_AT IS NULL")
    onboarding = (
        accts.groupBy("cust_id")
        .agg(F.min("open_date").alias("onboarding_date"))
    )
    first_day = accts.join(onboarding, "cust_id").where(F.col("open_date") == F.col("onboarding_date"))
    per_customer = first_day.groupBy("cust_id", "onboarding_date").agg(
        F.max(F.when(F.col("account_type") == "SAVINGS", 1).otherwise(0)).alias("has_savings"),
        F.countDistinct("prod_id").alias("products_on_day_one"),
    )
    daily = per_customer.groupBy(F.col("onboarding_date").alias("date")).agg(
        F.count("*").alias("new_customers"),
        F.sum("has_savings").alias("new_savings_customers"),
        F.sum(F.when(F.col("products_on_day_one") >= 2, 1).otherwise(0)).alias("new_multi_product_customers"),
    )
    calendar = spark.read.table(gold("dim_date")).select("date")
    batch_dates = spark.read.table(gold("as_of_dates")).where("as_of_type = 'BATCH'")
    last_batch = batch_dates.agg(F.max("as_of_date").alias("last_batch"))
    first_onboarding = onboarding.agg(F.min("onboarding_date").alias("first_day"))
    days = (
        calendar.crossJoin(last_batch).crossJoin(first_onboarding)
        .where((F.col("date") <= F.col("last_batch")) & (F.col("date") >= F.col("first_day")))
        .select("date")
    )
    no_accounts = (
        spark.read.table(silver("customers_scd2")).where("__END_AT IS NULL")
        .join(onboarding, "cust_id", "left_anti").agg(F.count("*").alias("customers_without_accounts"))
    )
    w30 = Window.orderBy("date").rowsBetween(-29, 0)
    out = (
        days.join(daily, "date", "left")
        .na.fill(0, ["new_customers", "new_savings_customers", "new_multi_product_customers"])
        .withColumn("rolling_30_day_new_customers", F.sum("new_customers").over(w30))
        .withColumn("rolling_30_day_new_savings_customers", F.sum("new_savings_customers").over(w30))
        .withColumn("rolling_30_day_new_multi_product_customers", F.sum("new_multi_product_customers").over(w30))
        .join(batch_dates.select(F.col("as_of_date").alias("date"), F.lit(True).alias("is_batch_date")), "date", "left")
        .na.fill(False, ["is_batch_date"])
        .crossJoin(no_accounts)
        .withColumnRenamed("date", "as_of_date")
    )
    return out


# ------------------------------------------------------------------ 4. tariff and product distribution
@dp.materialized_view(
    name=gold("report_tariff_distribution"),
    comment=(
        "Report 4: distinct customers and accounts by applied tariff and product, with the preferential customer "
        "count. Each row is counted at its own level (cube), so customers are never double-counted by adding rows. "
        "'ALL' means that dimension is not split."
    ),
    table_properties={"quality": "gold"},
)
def report_tariff_distribution():
    f = _fact()
    g = f.cube("as_of_date", "applied_tariff", "prod_id").agg(
        F.max("as_of_type").alias("as_of_type"),
        F.countDistinct("cust_id").alias("distinct_customers"),
        F.countDistinct("acc_id").alias("distinct_accounts"),
        F.countDistinct(F.when(F.col("winning_rule_id").isNotNull(), F.col("cust_id"))).alias("preferential_customers"),
        F.max("product_name").alias("_product_name"),
    )
    return (
        g.where(F.col("as_of_date").isNotNull())
        .select(
            "as_of_date",
            "as_of_type",
            F.coalesce(F.col("applied_tariff").cast("string"), F.lit("ALL")).alias("applied_tariff"),
            F.coalesce(F.col("prod_id"), F.lit("ALL")).alias("prod_id"),
            F.when(F.col("prod_id").isNotNull(), F.col("_product_name")).alias("product_name"),
            "distinct_customers",
            "distinct_accounts",
            "preferential_customers",
        )
    )


# ------------------------------------------------------------------ 5. preferential benefit cost (30 days)
@dp.materialized_view(
    name=gold("report_preferential_cost"),
    comment=(
        "Report 5: per date, tariff and savings product: eligible customers, standard, preferential and incremental "
        "daily cost, and the rolling 30-day incremental cost. Cost = balance x rate / (100 x 365) at an assumed "
        "balance per account (A09). Negative differences are reported separately, not hidden (A08)."
    ),
    table_properties={"quality": "gold"},
)
def report_preferential_cost():
    k = F.lit(ASSUMED_BALANCE) / (100 * 365)
    eligible = _fact().where("account_type = 'SAVINGS' AND winning_rule_id IS NOT NULL")
    daily = eligible.groupBy("as_of_date", "as_of_type", "applied_tariff", "prod_id", "product_name").agg(
        F.countDistinct("cust_id").alias("eligible_customers"),
        F.count("*").alias("eligible_accounts"),
        F.round(F.sum(k * F.col("default_rate")), 2).alias("standard_daily_cost"),
        F.round(F.sum(k * F.col("applied_rate")), 2).alias("preferential_daily_cost"),
        F.round(F.sum(k * F.col("rate_difference")), 2).alias("incremental_daily_cost"),
        F.round(F.sum(F.when(F.col("rate_difference") > 0, k * F.col("rate_difference")).otherwise(0)), 2).alias("extra_cost_where_paid_more"),
        F.round(F.sum(F.when(F.col("rate_difference") < 0, k * F.col("rate_difference")).otherwise(0)), 2).alias("saving_where_paid_less"),
    )
    seconds = F.col("as_of_date").cast("timestamp").cast("long")
    w = Window.partitionBy("applied_tariff", "prod_id").orderBy(seconds).rangeBetween(-29 * 86400, 0)
    return daily.withColumn("rolling_30_day_incremental_cost", F.round(F.sum("incremental_daily_cost").over(w), 2)).withColumn(
        "assumed_balance_per_account", F.lit(ASSUMED_BALANCE)
    )
