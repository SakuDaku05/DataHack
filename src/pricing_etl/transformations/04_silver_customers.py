"""SILVER - customers: typed, validated, then historised (SCD Type 2).

Order of work (decisions A15 to A18 in docs/ASSUMPTIONS.md):
  1. customers_std      every bronze row typed, with hard rules (reject) and soft rules (flag)
  2. v_customer_changes valid rows only, VALID FIRST then de-duplicated by Auto CDC
  3. customers_scd2     history, ordered by last_updated then file line, never by arrival
Rejected rows are not dropped: they appear in silver.quarantine with the reason.
"""
from pyspark import pipelines as dp
from pyspark.sql import functions as F
from utilities import dq

CATALOG = spark.conf.get("catalog")


def silver(name):
    return f"{CATALOG}.silver.{name}"


CUSTOMER_RAW = ["cust_id", "cust_nm", "dob", "deceased", "married", "profession", "contact", "last_updated"]
# Columns whose change opens a new history row. Contact is personal data that does not
# drive pricing, so a contact change updates the current row in place.
CUSTOMER_TRACKED = ["cust_nm", "dob", "deceased", "married", "profession"]


@dp.table(
    name=silver("customers_std"),
    comment="Every bronze customer row, typed and checked. Valid and rejected rows both kept for audit.",
    table_properties={"quality": "silver"},
)
@dp.expect_all(
    {
        "cust_id_wellformed": "cust_id RLIKE '^C[0-9]{5}$'",
        "dob_valid": "dob IS NOT NULL",
        "married_flag_valid": "married IN ('Y', 'N')",
        "deceased_flag_valid": "deceased IN ('Y', 'N')",
    }
)
def customers_std():
    b = spark.readStream.table("bronze_customers")
    s = b.select(
        F.lit("customers").alias("source_entity"),
        F.upper(dq.blank_to_null("cust_id")).alias("cust_id"),
        dq.blank_to_null("cust_nm").alias("cust_nm"),
        dq.date_col("dob").alias("dob"),
        F.upper(dq.blank_to_null("deceased")).alias("deceased"),
        F.upper(dq.blank_to_null("married")).alias("married"),
        dq.blank_to_null("profession").alias("profession"),
        dq.blank_to_null("contact").alias("contact"),
        dq.timestamp_col("last_updated").alias("last_updated_ts"),
        "_batch_date",
        "_source_file_name",
        "_line_no",
        "_ingest_ts",
        F.to_json(F.struct(*[F.col(c) for c in CUSTOMER_RAW])).alias("raw_record"),
    )

    hard = {
        "invalid_cust_id": ~F.coalesce(F.col("cust_id").rlike("^C[0-9]{5}$"), F.lit(False)),
        "invalid_or_missing_dob": F.col("dob").isNull(),
        "dob_after_batch_date": F.col("dob") > F.col("_batch_date"),
        "invalid_married_flag": ~F.coalesce(F.col("married").isin("Y", "N"), F.lit(False)),
        "invalid_deceased_flag": ~F.coalesce(F.col("deceased").isin("Y", "N"), F.lit(False)),
        "invalid_last_updated": F.col("last_updated_ts").isNull(),
    }
    soft = {
        "contact_missing_or_malformed": ~F.coalesce(F.col("contact").rlike("^[0-9]{10}$"), F.lit(False)),
        "name_missing": F.col("cust_nm").isNull(),
        "profession_missing": F.col("profession").isNull(),
    }
    s = dq.with_quality_flags(s, hard, soft)
    return s.withColumn(
        "record_hash", F.xxhash64("cust_id", "cust_nm", "dob", "deceased", "married", "profession", "contact")
    ).withColumn("tracked_hash", F.xxhash64(*CUSTOMER_TRACKED))


@dp.temporary_view()
def v_customer_changes():
    """Valid rows only. The sequence is (last_updated, batch, line): a later last_updated always
    wins, and if two rows share a timestamp the later line in the file wins."""
    return (
        spark.readStream.table(silver("customers_std"))
        .filter("is_valid")
        .select(
            "cust_id",
            "cust_nm",
            "dob",
            "deceased",
            "married",
            "profession",
            "contact",
            F.struct(
                F.col("last_updated_ts").alias("ts"),
                F.col("_batch_date").alias("batch_date"),
                F.col("_line_no").alias("line_no"),
            ).alias("_seq"),
        )
    )


dp.create_streaming_table(
    name=silver("customers_scd2"),
    comment=(
        "Customer history (SCD Type 2). __START_AT.ts / __END_AT.ts are the last_updated timestamps "
        "between which a version was current. A late-arriving older row becomes a past version; it never overwrites the current one."
    ),
    table_properties={"quality": "silver"},
)
dp.create_auto_cdc_flow(
    target=silver("customers_scd2"),
    source="v_customer_changes",
    keys=["cust_id"],
    sequence_by="_seq",
    stored_as_scd_type=2,
    except_column_list=["_seq"],
    track_history_column_list=CUSTOMER_TRACKED,
)
