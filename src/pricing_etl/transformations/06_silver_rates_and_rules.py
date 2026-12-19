"""SILVER - interest rates, products and eligibility rules.

interest_std / interest_rates_scd2  tariff rates with effective dating (a rate is effective from its batch date)
products                           reference table, latest valid row per product
eligibility_rules                  the business rules as data: condition text parsed into field / operator / value
Bad rows never change a price: they go to silver.quarantine and the previous rate stays in force.
"""
from pyspark import pipelines as dp
from pyspark.sql import Window
from pyspark.sql import functions as F
from utilities import dq

CATALOG = spark.conf.get("catalog")


def silver(name):
    return f"{CATALOG}.silver.{name}"


# Fields a rule condition may reference. A condition naming anything else is rejected, so the
# rule engine never evaluates free text.
ALLOWED_RULE_FIELDS = ["married", "age", "distinct_active_products"]
RULE_CONDITION_REGEX = r"^([A-Za-z_]+)\s*(>=|<=|=|>|<)\s*([A-Za-z0-9_.]+)$"


# ------------------------------------------------------------------ interest
@dp.table(
    name=silver("interest_std"),
    comment="Every bronze interest row, typed and checked. Negative, non-numeric and malformed rows are rejected.",
    table_properties={"quality": "silver"},
)
@dp.expect_all({"tariff_valid": "tariff IS NOT NULL AND tariff > 0", "rate_valid": "interest_rate IS NOT NULL AND interest_rate > 0"})
def interest_std():
    b = spark.readStream.table("bronze_interest")
    s = b.select(
        F.lit("interest").alias("source_entity"),
        F.expr("try_cast(trim(tariff) AS INT)").alias("tariff"),
        F.expr("try_cast(trim(interest_rate) AS DECIMAL(9,4))").alias("interest_rate"),
        dq.blank_to_null("tariff").alias("_raw_tariff"),
        dq.blank_to_null("interest_rate").alias("_raw_rate"),
        "_batch_date",
        "_source_file_name",
        "_line_no",
        "_ingest_ts",
        F.to_json(F.struct("tariff", "interest_rate")).alias("raw_record"),
    )
    hard = {
        "invalid_tariff": F.col("tariff").isNull() | (F.col("tariff") <= 0),
        "non_numeric_interest_rate": F.col("interest_rate").isNull(),
        "non_positive_interest_rate": F.col("interest_rate") <= 0,
        "implausible_interest_rate_over_100": F.col("interest_rate") > 100,
    }
    s = dq.with_quality_flags(s, hard, {})
    return s.withColumn("record_hash", F.xxhash64("tariff", "interest_rate")).withColumn(
        "tracked_hash", F.xxhash64("interest_rate")
    )


@dp.temporary_view()
def v_interest_changes():
    return (
        spark.readStream.table(silver("interest_std"))
        .filter("is_valid")
        .select(
            "tariff",
            "interest_rate",
            F.struct(F.col("_batch_date").alias("batch_date"), F.col("_line_no").alias("line_no")).alias("_seq"),
        )
    )


dp.create_streaming_table(
    name=silver("interest_rates_scd2"),
    comment=(
        "Interest rate history per tariff (SCD Type 2). __START_AT.batch_date is the date a rate took effect; "
        "__END_AT.batch_date is when the next rate replaced it (exclusive)."
    ),
    table_properties={"quality": "silver"},
)
dp.create_auto_cdc_flow(
    target=silver("interest_rates_scd2"),
    source="v_interest_changes",
    keys=["tariff"],
    sequence_by="_seq",
    stored_as_scd_type=2,
    except_column_list=["_seq"],
    track_history_column_list=["interest_rate"],
)


# ------------------------------------------------------------------ products
@dp.materialized_view(
    name=silver("products"),
    comment="Product reference data. is_current marks the latest valid row per product.",
    table_properties={"quality": "silver"},
)
def products():
    b = spark.read.table("bronze_products")
    s = b.select(
        F.lit("products").alias("source_entity"),
        F.upper(dq.blank_to_null("prod_id")).alias("prod_id"),
        dq.blank_to_null("produ_nm").alias("product_name"),
        F.expr("try_cast(trim(tariff) AS INT)").alias("default_tariff"),
        "_batch_date",
        "_source_file_name",
        "_line_no",
        "_ingest_ts",
        F.to_json(F.struct("prod_id", "produ_nm", "tariff")).alias("raw_record"),
    )
    s = s.withColumn(
        "product_type",
        F.when(F.substring("prod_id", 2, 2) == "CA", "CURRENT")
        .when(F.substring("prod_id", 2, 2) == "SA", "SAVINGS")
        .when(F.substring("prod_id", 2, 2) == "LN", "LOAN"),
    )
    hard = {
        "invalid_prod_id": ~F.coalesce(F.col("prod_id").rlike("^P(CA|SA|LN)[0-9]{2}$"), F.lit(False)),
        "invalid_default_tariff": F.col("default_tariff").isNull() | (F.col("default_tariff") <= 0),
    }
    s = dq.with_quality_flags(s, hard, {"product_name_missing": F.col("product_name").isNull()})
    latest = Window.partitionBy("prod_id").orderBy(F.col("_batch_date").desc(), F.col("_line_no").desc())
    return s.withColumn("_rn", F.when(F.col("is_valid"), F.row_number().over(latest))).withColumn(
        "is_current", F.col("_rn") == 1
    ).drop("_rn")


# --------------------------------------------------------- eligibility rules
@dp.materialized_view(
    name=silver("eligibility_rules"),
    comment=(
        "Eligibility rules as data. The condition text is parsed into field / operator / value; a condition that "
        "does not parse, or names a field we do not support, is rejected. is_current marks the latest valid row per rule."
    ),
    table_properties={"quality": "silver"},
)
def eligibility_rules():
    b = spark.read.table("bronze_eligibility")
    cond = F.trim(F.col("condition"))
    s = b.select(
        F.lit("eligibility").alias("source_entity"),
        F.upper(dq.blank_to_null("rule_id")).alias("rule_id"),
        cond.alias("condition_text"),
        F.nullif(F.lower(F.regexp_extract(cond, RULE_CONDITION_REGEX, 1)), F.lit("")).alias("rule_field"),
        F.nullif(F.regexp_extract(cond, RULE_CONDITION_REGEX, 2), F.lit("")).alias("rule_op"),
        F.nullif(F.upper(F.regexp_extract(cond, RULE_CONDITION_REGEX, 3)), F.lit("")).alias("rule_value"),
        F.expr("try_cast(trim(tariff) AS INT)").alias("tariff"),
        F.expr("try_cast(trim(priority) AS INT)").alias("priority"),
        dq.date_col("effective_from").alias("effective_from"),
        dq.date_col("effective_to").alias("effective_to"),
        dq.blank_to_null("effective_to").alias("_raw_to"),
        "_batch_date",
        "_source_file_name",
        "_line_no",
        "_ingest_ts",
        F.to_json(F.struct("rule_id", "condition", "tariff", "priority", "effective_from", "effective_to")).alias("raw_record"),
    )
    hard = {
        "missing_rule_id": F.col("rule_id").isNull(),
        "condition_not_parseable": F.col("rule_field").isNull() | F.col("rule_op").isNull() | F.col("rule_value").isNull(),
        "unsupported_rule_field": F.col("rule_field").isNotNull() & ~F.col("rule_field").isin(*ALLOWED_RULE_FIELDS),
        "invalid_tariff": F.col("tariff").isNull() | (F.col("tariff") <= 0),
        "invalid_priority": F.col("priority").isNull(),
        "invalid_effective_from": F.col("effective_from").isNull(),
        "invalid_effective_to": F.col("_raw_to").isNotNull() & F.col("effective_to").isNull(),
        "effective_to_before_from": F.col("effective_to") < F.col("effective_from"),
    }
    s = dq.with_quality_flags(s, hard, {})
    latest = Window.partitionBy("rule_id").orderBy(F.col("_batch_date").desc(), F.col("_line_no").desc())
    return s.withColumn("_rn", F.when(F.col("is_valid"), F.row_number().over(latest))).withColumn(
        "is_current", F.col("_rn") == 1
    ).drop("_rn", "_raw_to")
