"""GOLD - dimensions (star schema).

Surrogate keys are abs(xxhash64(...)) so they are never negative; row_no is a separate, display-only
running number (it changes between refreshes, so never join on it).
A dimension row is one VERSION of the thing, so the fact table can join to the version that was
current on the pricing date.

as_of_dates lists every date we price for: each batch date (BATCH) plus any projection dates
configured for demonstrations such as the age-61 flip (PROJECTION).
"""
from pyspark import pipelines as dp
from pyspark.sql import Window
from pyspark.sql import functions as F
from utilities import dq

CATALOG = spark.conf.get("catalog")


def silver(name):
    return f"{CATALOG}.silver.{name}"


def gold(name):
    return f"{CATALOG}.gold.{name}"


def _row_no(order_cols):
    return F.row_number().over(Window.orderBy(*order_cols))


@dp.materialized_view(
    name=gold("as_of_dates"),
    comment="Dates we price for: every batch date, plus projection dates from pipeline configuration.",
    table_properties={"quality": "gold"},
)
def as_of_dates():
    batch = (
        spark.read.table("bronze_bank_files")
        .select(F.col("_batch_date").alias("as_of_date"))
        .distinct()
        .withColumn("as_of_type", F.lit("BATCH"))
    )
    projection_list = spark.conf.get("projection_dates", "")
    projection = (
        spark.range(1)
        .select(F.explode(F.split(F.lit(projection_list), ",")).alias("d"))
        .select(F.to_date(F.trim("d")).alias("as_of_date"))
        .where("as_of_date IS NOT NULL")
        .withColumn("as_of_type", F.lit("PROJECTION"))
    )
    return batch.unionByName(projection).dropDuplicates(["as_of_date"])


@dp.materialized_view(
    name=gold("dim_customer"),
    comment="Customer versions. Contact details are deliberately left out (personal data, not needed for pricing).",
    table_properties={"quality": "gold"},
)
def dim_customer():
    c = spark.read.table(silver("customers_scd2"))
    return c.select(
        dq.surrogate_key(F.col("cust_id"), F.col("__START_AT.ts").cast("string"), F.col("__START_AT.batch_date").cast("string"), F.col("__START_AT.line_no")).alias("customer_key"),
        _row_no([F.col("cust_id"), F.col("__START_AT.ts")]).alias("row_no"),
        "cust_id",
        "cust_nm",
        "dob",
        (F.col("deceased") == "Y").alias("is_deceased"),
        "married",
        "profession",
        F.to_date(F.col("__START_AT.ts")).alias("effective_from"),
        F.to_date(F.col("__END_AT.ts")).alias("effective_to"),
        F.col("__END_AT").isNull().alias("is_current"),
    )


@dp.materialized_view(
    name=gold("dim_account"),
    comment="Account versions: product, owner and open/close/maturity dates over time.",
    table_properties={"quality": "gold"},
)
def dim_account():
    a = spark.read.table(silver("accounts_scd2"))
    return a.select(
        dq.surrogate_key(F.col("acc_id"), F.col("__START_AT.ts").cast("string"), F.col("__START_AT.batch_date").cast("string"), F.col("__START_AT.line_no")).alias("account_key"),
        _row_no([F.col("acc_id"), F.col("__START_AT.ts")]).alias("row_no"),
        "acc_id",
        "cust_id",
        "account_type",
        "prod_id",
        "open_date",
        "close_date",
        "maturity_date",
        F.to_date(F.col("__START_AT.ts")).alias("effective_from"),
        F.to_date(F.col("__END_AT.ts")).alias("effective_to"),
        F.col("__END_AT").isNull().alias("is_current"),
    )


@dp.materialized_view(
    name=gold("dim_product"),
    comment="Products with their default tariff (the standard rate when no preferential rule applies).",
    table_properties={"quality": "gold"},
)
def dim_product():
    p = spark.read.table(silver("products")).where("is_valid AND is_current")
    return p.select(
        dq.surrogate_key(F.col("prod_id")).alias("product_key"),
        _row_no([F.col("prod_id")]).alias("row_no"),
        "prod_id",
        "product_name",
        "product_type",
        "default_tariff",
    )


@dp.materialized_view(
    name=gold("dim_tariff"),
    comment="Tariff rate versions with the dates each rate was in force (effective_to is exclusive).",
    table_properties={"quality": "gold"},
)
def dim_tariff():
    r = spark.read.table(silver("interest_rates_scd2"))
    return r.select(
        dq.surrogate_key(F.col("tariff"), F.col("__START_AT.batch_date").cast("string"), F.col("__START_AT.line_no")).alias("tariff_key"),
        _row_no([F.col("tariff"), F.col("__START_AT.batch_date")]).alias("row_no"),
        "tariff",
        "interest_rate",
        F.col("__START_AT.batch_date").alias("effective_from"),
        F.col("__END_AT.batch_date").alias("effective_to"),
        F.col("__END_AT").isNull().alias("is_current"),
    )


@dp.materialized_view(
    name=gold("dim_date"),
    comment="Calendar from the earliest account open date to the latest pricing date.",
    table_properties={"quality": "gold"},
)
def dim_date():
    lo = spark.read.table(silver("accounts_scd2")).agg(F.min("open_date").alias("lo"))
    hi = spark.read.table(gold("as_of_dates")).agg(F.max("as_of_date").alias("hi"))
    spine = lo.crossJoin(hi).select(F.explode(F.sequence("lo", "hi")).alias("date"))
    return spine.select(
        dq.surrogate_key(F.col("date")).alias("date_key"),
        "date",
        F.year("date").alias("year"),
        F.quarter("date").alias("quarter"),
        F.month("date").alias("month"),
        F.date_format("date", "MMMM").alias("month_name"),
        F.dayofmonth("date").alias("day"),
        F.date_format("date", "EEEE").alias("weekday"),
    )
