"""Small, reusable column helpers shared by the silver and gold transformations.

They only build Spark column expressions (no Python UDFs), so they run the same
everywhere and each one can be read on its own.
"""
from pyspark.sql import functions as F


def blank_to_null(name):
    """Trim a text column and turn an empty string into NULL."""
    return F.nullif(F.trim(F.col(name)), F.lit(""))


def date_col(name, fmt="yyyy-MM-dd"):
    """Parse a text column as a date. Impossible dates (1980-02-30) and junk become NULL."""
    return F.expr(f"try_to_date(nullif(trim(`{name}`), ''), '{fmt}')")


def timestamp_col(name, fmt="yyyy-MM-dd HH:mm:ss"):
    """Parse a text column as a timestamp. Junk becomes NULL."""
    return F.expr(f"try_to_timestamp(nullif(trim(`{name}`), ''), '{fmt}')")


def flag_array(rules):
    """Names of the rules that fired. `rules` maps a rule name to a boolean condition."""
    # cast: with no rules the array would have no element type (NullType), which Delta cannot store
    fired = F.array(*[F.when(cond, F.lit(name)) for name, cond in rules.items()]).cast("array<string>")
    return F.array_compact(fired)


def with_quality_flags(df, hard, soft):
    """Add dq_failed_rules (hard: row is rejected), dq_warnings (soft: kept and flagged), is_valid."""
    return (
        df.withColumn("dq_failed_rules", flag_array(hard))
        .withColumn("dq_warnings", flag_array(soft))
        .withColumn("is_valid", F.size("dq_failed_rules") == 0)
    )


def active_at(start, end, as_of):
    """True when a version that starts on `start` and ends (exclusive) on `end` is current on `as_of`.
    `end` is NULL for the current version."""
    return (start <= as_of) & (end.isNull() | (end > as_of))


def surrogate_key(*cols):
    """Non-negative hash key. xxhash64 alone can be negative, so we take abs()."""
    return F.abs(F.xxhash64(*cols))
