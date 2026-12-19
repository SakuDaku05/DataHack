"""BRONZE step 2 - one table per section (entity), all columns STRING.

Columns are found by NAME from the file's own HEADER line, not by position, so:
  * a reordered column still lands in the right place,
  * a removed column becomes NULL (silver checks required columns),
  * a new or renamed column is not lost: it is kept in _unmapped_columns.
Typing, validation and de-duplication happen in silver, so a bad value can never
stop ingestion.
"""
from pyspark import pipelines as dp
from pyspark.sql import functions as F

# Columns the business expects per section (from the problem brief and the files).
ENTITY_COLUMNS = {
    "customers": ["cust_id", "cust_nm", "dob", "deceased", "married", "profession", "contact", "last_updated"],
    "current_accounts": ["cust_id", "acc_id", "prod_id", "open_date", "close_date", "last_updated"],
    "savings_accounts": ["cust_id", "acc_id", "prod_id", "open_date", "close_date", "maturity_date", "last_updated"],
    "loan_accounts": ["cust_id", "acc_id", "prod_id", "open_date", "close_date", "last_updated"],
    "products": ["prod_id", "produ_nm", "tariff"],
    "interest": ["tariff", "interest_rate"],
    "eligibility": ["rule_id", "condition", "tariff", "priority", "effective_from", "effective_to"],
}


def _value_of(column: str):
    """Value of `column` found by its position in this record's own header (NULL if absent)."""
    position = F.array_position(F.col("header"), F.lit(column))  # 1-based, 0 when absent
    return F.when(position > 0, F.try_element_at(F.col("fields"), position.cast("int")))


def _unmapped(columns: list):
    """Header columns we did not expect, kept as a name -> value map so nothing is lost."""
    paired = F.zip_with(
        "header", "fields", lambda name, value: F.struct(name.alias("name"), value.alias("value"))
    )
    extra = F.filter(paired, lambda p: p["name"].isNotNull() & ~p["name"].isin(*columns))
    return F.map_from_entries(extra)


def _define_entity_table(entity: str, columns: list):
    @dp.table(
        name=f"bronze_{entity}",
        comment=f"Raw '{entity}' rows from every daily bank file (all STRING, append-only).",
        table_properties={"quality": "bronze"},
    )
    def _entity_table():
        records = spark.readStream.table("bronze_bank_records").where(
            (F.col("record_type") == "DATA") & (F.col("entity") == entity)
        )
        return records.select(
            *[_value_of(c).alias(c) for c in columns],
            _unmapped(columns).alias("_unmapped_columns"),
            F.size("header").alias("_header_width"),
            F.size("fields").alias("_field_count"),
            "_source_file",
            "_source_file_name",
            "_batch_date",
            "_line_no",
            "_file_modified_ts",
            "_ingest_ts",
        )

    return _entity_table


for _entity, _columns in ENTITY_COLUMNS.items():
    _define_entity_table(_entity, _columns)


@dp.materialized_view(
    name="bronze_schema_check",
    comment=(
        "Per file and section: columns we expect but the header lacks (missing), header columns we did not expect "
        "(unexpected, e.g. a new or renamed column) and whether the order changed. This is the required-columns check."
    ),
    table_properties={"quality": "bronze"},
)
@dp.expect("no_missing_columns", "size(missing_columns) = 0")
def bronze_schema_check():
    expected_by_entity = F.create_map(
        *[x for e, cols in ENTITY_COLUMNS.items() for x in (F.lit(e), F.array(*[F.lit(c) for c in cols]))]
    )
    headers = spark.read.table("bronze_bank_records").where(F.col("record_type") == "HEADER")
    checked = headers.select(
        "_source_file_name",
        "_batch_date",
        "entity",
        F.col("header").alias("actual_columns"),
        expected_by_entity[F.col("entity")].alias("expected_columns"),
    )
    return checked.select(
        "_source_file_name",
        "_batch_date",
        "entity",
        "actual_columns",
        "expected_columns",
        F.coalesce(F.array_except("expected_columns", "actual_columns"), F.array()).alias("missing_columns"),
        F.coalesce(F.array_except("actual_columns", "expected_columns"), F.array()).alias("unexpected_columns"),
        (
            F.array_intersect("actual_columns", "expected_columns")
            != F.array_intersect("expected_columns", "actual_columns")
        ).alias("column_order_changed"),
    )
