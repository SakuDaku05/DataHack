"""BRONZE step 1 - land every file whole, then split it into record lines.

Each daily file (my_bank_DDMMYYYYhhmmss.csv) holds several tables in one
pipe-delimited file:

    HEADER|customers|cust_id|cust_nm|...     <- section name and its column names
    DATA|C00001|Vikram Sinha|...              <- a row of the section above it
    TRAILER|customers|253                     <- how many rows the sender says it sent

A normal CSV reader cannot parse that, so:

1. bronze_bank_files   keeps each file exactly as received (one row per file).
                       Raw data is never altered, so any batch can be replayed.
2. bronze_bank_records splits the file into lines and gives every line its
                       record type, section (entity), column names and values.
                       A DATA line belongs to the last HEADER line above it.

Only built-in Spark functions are used (no Python UDF), so the parsing runs
identically on serverless compute and is easy to inspect.
"""
from pyspark import pipelines as dp
from pyspark.sql import functions as F

# File name carries the batch date: my_bank_16122026121212.csv -> 2026-12-16
FILE_NAME_PATTERN = r"my_bank_(\d{2})(\d{2})(\d{4})\d{6}"


@dp.table(
    name="bronze_bank_files",
    comment="Every daily bank file exactly as received, one row per file (append-only).",
    table_properties={"quality": "bronze"},
)
def bronze_bank_files():
    raw = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "text")
        .option("wholetext", "true")  # one row per file, so line order is preserved
        .option("pathGlobFilter", "my_bank_*.csv")
        # Only files directly in the landing folder: Auto Loader looks in sub-folders by default, so we name
        # the file pattern in the path (a * never crosses a folder boundary). Test files live in a sub-folder.
        .load(spark.conf.get("source_path").rstrip("/") + "/my_bank_*.csv")
    )

    path = F.col("_metadata.file_path")
    return raw.select(
        F.col("value").alias("file_text"),
        path.alias("_source_file"),
        F.col("_metadata.file_name").alias("_source_file_name"),
        F.col("_metadata.file_modification_time").alias("_file_modified_ts"),
        F.current_timestamp().alias("_ingest_ts"),
        # Batch date comes from the file name (day, month, year -> year-month-day).
        F.to_date(
            F.concat_ws(
                "-",
                F.regexp_extract(path, FILE_NAME_PATTERN, 3),
                F.regexp_extract(path, FILE_NAME_PATTERN, 2),
                F.regexp_extract(path, FILE_NAME_PATTERN, 1),
            )
        ).alias("_batch_date"),
    )


@dp.table(
    name="bronze_bank_records",
    comment=(
        "Every line of every bank file with its record type (HEADER, DATA, TRAILER), "
        "section name, column names and values. All values stay STRING."
    ),
    table_properties={"quality": "bronze"},
)
def bronze_bank_records():
    files = spark.readStream.table("bronze_bank_files")

    # 1. Split the file into lines (drop Windows carriage returns first).
    lines = F.split(F.regexp_replace("file_text", "\r", ""), "\n")
    per_file = files.select(
        "_source_file",
        "_source_file_name",
        "_file_modified_ts",
        "_ingest_ts",
        "_batch_date",
        lines.alias("lines"),
    )

    # 2. Find every HEADER line in the file, with its position.
    per_file = per_file.withColumn(
        "header_lines",
        F.filter(
            F.transform(
                F.sequence(F.lit(0), F.size("lines") - 1),
                lambda i: F.struct(i.alias("pos"), F.col("lines")[i].alias("line")),
            ),
            lambda h: h["line"].startswith("HEADER|"),
        ),
    )

    # 3. One row per line.
    rows = per_file.select(
        "_source_file",
        "_source_file_name",
        "_file_modified_ts",
        "_ingest_ts",
        "_batch_date",
        "header_lines",
        F.posexplode("lines").alias("pos", "line"),
    ).where(F.length(F.trim("line")) > 0)

    parts = F.split(F.col("line"), r"\|")
    record_type = F.upper(F.trim(F.try_element_at(parts, F.lit(1))))

    # 4. A line belongs to the last HEADER at or above it (a HEADER belongs to itself).
    current_header = F.array_max(
        F.filter("header_lines", lambda h: h["pos"] <= F.col("pos"))
    )
    header_parts = F.split(current_header["line"], r"\|")

    return rows.select(
        "_source_file",
        "_source_file_name",
        "_file_modified_ts",
        "_ingest_ts",
        "_batch_date",
        (F.col("pos") + 1).alias("_line_no"),
        record_type.alias("record_type"),
        # A TRAILER names its own section; HEADER and DATA take it from the header.
        F.when(record_type == "TRAILER", F.try_element_at(parts, F.lit(2)))
        .otherwise(F.try_element_at(header_parts, F.lit(2)))
        .alias("entity"),
        # Column names from the governing HEADER line.
        F.slice(header_parts, 3, F.size(header_parts)).alias("header"),
        # Values: DATA drops the leading "DATA"; HEADER and TRAILER drop two leading fields.
        F.when(record_type == "DATA", F.slice(parts, 2, F.size(parts)))
        .otherwise(F.slice(parts, 3, F.size(parts)))
        .alias("fields"),
        F.col("line").alias("raw_line"),
    )
