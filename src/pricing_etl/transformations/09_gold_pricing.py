"""GOLD - eligibility resolution and daily pricing (fact_daily_pricing).

For each date we price (as_of_dates) and each savings or loan account active on that date:
  1. take the customer, account and rate versions that were current on that date (point-in-time),
  2. work out the customer's age and distinct active products as of that date,
  3. evaluate the eligibility rules (read from the data, not hard-coded),
  4. pick the highest-priority matching rule whose tariff has a rate on that date,
  5. fall back as documented in docs/ASSUMPTIONS.md (A05 to A08) and record why.

Because age is computed from dob on each date, a customer who turns 61 moves to tariff 7 with no
change in the source data (A14).
"""
from pyspark import pipelines as dp
from pyspark.sql import Window
from pyspark.sql import functions as F
from utilities import dq

CATALOG = spark.conf.get("catalog")
RULES_APPLY_TO_LOANS = spark.conf.get("rules_apply_to_loans", "false").lower() == "true"
FLOOR_AT_STANDARD = spark.conf.get("floor_at_standard", "false").lower() == "true"


def silver(name):
    return f"{CATALOG}.silver.{name}"


def gold(name):
    return f"{CATALOG}.gold.{name}"


def _versions_active_on(df, start_col, end_col, dates):
    """Join each version to the dates on which it was current."""
    return df.join(dates, dq.active_at(F.col(start_col), F.col(end_col), F.col("as_of_date")))


@dp.materialized_view(
    name=gold("fact_daily_pricing"),
    comment=(
        "One row per as-of date and active savings or loan account: default tariff and rate, the applied tariff and rate, "
        "the winning rule and why. Point-in-time: it uses the customer, account and rate versions current on that date."
    ),
    table_properties={"quality": "gold"},
)
def fact_daily_pricing():
    all_dates = spark.read.table(gold("as_of_dates"))
    dates = all_dates.select("as_of_date")  # one column only, so joins never create duplicate column names

    # ---- point-in-time versions
    customers = spark.read.table(silver("customers_scd2")).select(
        "cust_id",
        "cust_nm",
        "dob",
        "deceased",
        "married",
        dq.surrogate_key(F.col("cust_id"), F.col("__START_AT.ts").cast("string"), F.col("__START_AT.batch_date").cast("string"), F.col("__START_AT.line_no")).alias("customer_key"),
        F.to_date(F.col("__START_AT.ts")).alias("v_start"),
        F.to_date(F.col("__END_AT.ts")).alias("v_end"),
    )
    customers_at = _versions_active_on(customers, "v_start", "v_end", dates).drop("v_start", "v_end")

    accounts = spark.read.table(silver("accounts_scd2")).select(
        "acc_id",
        "cust_id",
        "account_type",
        "prod_id",
        "open_date",
        "close_date",
        "maturity_date",
        dq.surrogate_key(F.col("acc_id"), F.col("__START_AT.ts").cast("string"), F.col("__START_AT.batch_date").cast("string"), F.col("__START_AT.line_no")).alias("account_key"),
        F.to_date(F.col("__START_AT.ts")).alias("v_start"),
        F.to_date(F.col("__END_AT.ts")).alias("v_end"),
    )
    # An account is active on a date when it has opened and has neither closed nor matured (A12).
    accounts_at = (
        _versions_active_on(accounts, "v_start", "v_end", dates)
        .where(
            (F.col("open_date") <= F.col("as_of_date"))
            & (F.col("close_date").isNull() | (F.col("close_date") > F.col("as_of_date")))
            & (F.col("maturity_date").isNull() | (F.col("maturity_date") > F.col("as_of_date")))
        )
        .drop("v_start", "v_end")
    )

    rates = spark.read.table(silver("interest_rates_scd2")).select(
        "tariff",
        "interest_rate",
        F.col("__START_AT.batch_date").alias("v_start"),
        F.col("__END_AT.batch_date").alias("v_end"),
    )
    rates_at = _versions_active_on(rates, "v_start", "v_end", dates).select("as_of_date", "tariff", "interest_rate")

    products = spark.read.table(silver("products")).where("is_valid AND is_current").select(
        "prod_id", "product_name", "default_tariff"
    )

    # ---- customer facts on each date: age and distinct active products (A13, A14)
    holdings = accounts_at.groupBy("as_of_date", "cust_id").agg(
        F.countDistinct("prod_id").alias("distinct_active_products")
    )
    d, b = F.col("as_of_date"), F.col("dob")
    age = F.year(d) - F.year(b) - F.when((F.month(d) * 100 + F.dayofmonth(d)) < (F.month(b) * 100 + F.dayofmonth(b)), 1).otherwise(0)
    customer_state = (
        customers_at.join(holdings, ["as_of_date", "cust_id"], "inner")
        .withColumn("age", age)
        .withColumn("is_deceased", F.col("deceased") == "Y")
    )

    # ---- evaluate every in-force rule for every customer (rules are data; no free-text evaluation)
    rules = spark.read.table(silver("eligibility_rules")).where("is_valid AND is_current").select(
        "rule_id",
        "rule_field",
        "rule_op",
        "rule_value",
        F.col("tariff").alias("rule_tariff"),
        "priority",
        F.col("effective_from").alias("r_from"),
        F.col("effective_to").alias("r_to"),
    )
    evaluated = (
        customer_state.crossJoin(rules)
        .where(dq.active_at(F.col("r_from"), F.col("r_to"), F.col("as_of_date")))
        .withColumn(
            "lhs_text",
            F.upper(
                F.when(F.col("rule_field") == "married", F.col("married"))
                .when(F.col("rule_field") == "age", F.col("age").cast("string"))
                .when(F.col("rule_field") == "distinct_active_products", F.col("distinct_active_products").cast("string"))
            ),
        )
        .withColumn("lhs_num", F.expr("try_cast(lhs_text AS DOUBLE)"))
        .withColumn("rhs_num", F.expr("try_cast(rule_value AS DOUBLE)"))
        .withColumn(
            "matches",
            F.coalesce(
                F.when(F.col("rule_op") == "=", F.col("lhs_text") == F.col("rule_value"))
                .when(F.col("rule_op") == ">", F.col("lhs_num") > F.col("rhs_num"))
                .when(F.col("rule_op") == ">=", F.col("lhs_num") >= F.col("rhs_num"))
                .when(F.col("rule_op") == "<", F.col("lhs_num") < F.col("rhs_num"))
                .when(F.col("rule_op") == "<=", F.col("lhs_num") <= F.col("rhs_num")),
                F.lit(False),
            ),
        )
        .where("matches AND NOT is_deceased")  # deceased customers get no preferential tariff (A07)
        .join(
            rates_at.withColumnRenamed("tariff", "rule_tariff").withColumnRenamed("interest_rate", "rule_rate"),
            ["as_of_date", "rule_tariff"],
            "left",
        )
    )

    # ---- matched rules, highest priority first (tie: lowest rule_id) (A01, A02)
    by_priority = lambda l, r: (  # noqa: E731
        F.when(l["priority"] > r["priority"], F.lit(-1))
        .when(l["priority"] < r["priority"], F.lit(1))
        .when(l["rule_id"] < r["rule_id"], F.lit(-1))
        .when(l["rule_id"] > r["rule_id"], F.lit(1))
        .otherwise(F.lit(0))
    )
    matched = evaluated.groupBy("as_of_date", "cust_id").agg(
        F.array_sort(
            F.collect_list(
                F.struct(
                    F.col("priority"),
                    F.col("rule_id"),
                    F.col("rule_tariff").alias("tariff"),
                    F.col("rule_rate").alias("rate"),
                )
            ),
            by_priority,
        ).alias("matched_rules")
    )

    # ---- price each savings / loan account
    default_rates = rates_at.select(
        "as_of_date",
        F.col("tariff").alias("default_tariff"),
        F.col("interest_rate").alias("default_rate"),
    )
    base = (
        accounts_at.where(F.col("account_type").isin("SAVINGS", "LOAN"))
        .join(customer_state.select("as_of_date", "cust_id", "customer_key", "age", "is_deceased", "distinct_active_products", "married"), ["as_of_date", "cust_id"], "left")
        .join(matched, ["as_of_date", "cust_id"], "left")
        .join(products, "prod_id", "left")
        .join(
            spark.read.table(silver("parent_wait")).select("acc_id", F.col("state").alias("wait_state")),
            "acc_id",
            "left",
        )
        .join(default_rates, ["as_of_date", "default_tariff"], "left")
        .join(all_dates, "as_of_date", "left")
    )

    usable = F.filter(F.col("matched_rules"), lambda m: m["rate"].isNotNull())
    winner = F.try_element_at(usable, F.lit(1))
    top_rule = F.try_element_at(F.col("matched_rules"), F.lit(1))
    rules_apply = (F.col("account_type") == "SAVINGS") | F.lit(RULES_APPLY_TO_LOANS)
    use_rule = rules_apply & ~F.coalesce(F.col("is_deceased"), F.lit(False)) & winner.isNotNull()

    priced = (
        base.withColumn("_use_rule", use_rule)
        .withColumn("applied_tariff", F.when(F.col("_use_rule"), winner["tariff"]).otherwise(F.col("default_tariff")))
        .withColumn("applied_rate", F.when(F.col("_use_rule"), winner["rate"]).otherwise(F.col("default_rate")))
        .withColumn("winning_rule_id", F.when(F.col("_use_rule"), winner["rule_id"]))
        .withColumn("rules_matched", F.transform(F.coalesce(F.col("matched_rules"), F.array()), lambda m: m["rule_id"]))
        .withColumn(
            "rules_skipped_no_rate",
            F.transform(
                F.filter(F.coalesce(F.col("matched_rules"), F.array()), lambda m: m["rate"].isNull()),
                lambda m: F.concat(m["rule_id"], F.lit(": tariff "), m["tariff"].cast("string"), F.lit(" has no rate")),
            ),
        )
    )
    if FLOOR_AT_STANDARD:  # optional switch (A08): never price below the product's standard rate
        priced = priced.withColumn(
            "applied_rate", F.when(F.col("_use_rule"), F.greatest("applied_rate", "default_rate")).otherwise(F.col("applied_rate"))
        )

    status = (
        F.when(F.col("customer_key").isNull() & (F.col("wait_state") == "EXPIRED"), "EXPIRED_NO_PARENT")
        .when(F.col("customer_key").isNull(), "NO_CUSTOMER_VERSION")
        .when(F.col("applied_rate").isNull(), "UNPRICED_NO_RATE")
        .when(F.coalesce(F.col("is_deceased"), F.lit(False)), "DEFAULT_DECEASED")
        .when(~rules_apply, "DEFAULT_LOAN_POLICY")
        .when(F.size("rules_matched") == 0, "DEFAULT_NO_RULE")
        .when(F.col("_use_rule") & (F.col("winning_rule_id") == top_rule["rule_id"]), "RULE_APPLIED")
        .when(F.col("_use_rule"), "RULE_FALLBACK_NEXT_RULE")
        .otherwise("DEFAULT_NO_RATE_FOR_RULES")
    )
    return priced.select(
        dq.surrogate_key(F.col("as_of_date"), F.col("acc_id")).alias("pricing_key"),
        F.row_number().over(Window.orderBy("as_of_date", "acc_id")).alias("row_no"),
        "as_of_date",
        "as_of_type",
        "cust_id",
        "customer_key",
        "acc_id",
        "account_key",
        "account_type",
        "prod_id",
        "product_name",
        "default_tariff",
        F.col("default_rate").cast("decimal(9,4)").alias("default_rate"),
        "applied_tariff",
        F.col("applied_rate").cast("decimal(9,4)").alias("applied_rate"),
        (F.col("applied_rate") - F.col("default_rate")).cast("decimal(9,4)").alias("rate_difference"),
        "winning_rule_id",
        "rules_matched",
        "rules_skipped_no_rate",
        status.alias("pricing_status"),
        F.coalesce(F.col("is_deceased"), F.lit(False)).alias("is_deceased"),
        "age",
        "distinct_active_products",
        "married",
    )
