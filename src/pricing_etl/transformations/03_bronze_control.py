"""BRONZE control - does each section hold as many rows as the sender's TRAILER says?

The sender ends every section with TRAILER|<entity>|<row count>. We count the DATA
rows we actually read and compare. A mismatch means a truncated or damaged file.
This is the first source-to-target reconciliation check; later layers add more.
"""
from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.materialized_view(
    name="bronze_file_control",
    comment="Per file and section: rows read versus the row count the sender declared in the TRAILER.",
    table_properties={"quality": "bronze"},
)
@dp.expect("trailer_count_matches_rows", "rows_match")
def bronze_file_control():
    records = spark.read.table("bronze_bank_records")

    read = (
        records.where(F.col("record_type") == "DATA")
        .groupBy("_source_file_name", "_batch_date", "entity")
        .agg(F.count("*").alias("rows_read"))
    )
    declared = (
        records.where(F.col("record_type") == "TRAILER")
        .select(
            "_source_file_name",
            "_batch_date",
            "entity",
            F.expr("try_cast(try_element_at(fields, 1) AS INT)").alias("rows_declared"),
        )
    )

    joined = read.join(declared, ["_source_file_name", "_batch_date", "entity"], "full_outer")
    return joined.select(
        "_source_file_name",
        "_batch_date",
        "entity",
        F.coalesce("rows_read", F.lit(0)).alias("rows_read"),
        "rows_declared",
        (F.coalesce("rows_read", F.lit(0)) == F.col("rows_declared")).alias("rows_match"),
    )
