"""Identify, consolidate, and validate duplicate media records in Silver.

Purpose
    Handle exact copies and repeated source record IDs within each platform.

Input
    A PySpark DataFrame with source_platform and source_record_id for
    record ID checks, plus the amount columns to sum during consolidation.

Output
    Duplicate reports for inspection, or two DataFrames from consolidation:
    the retained and consolidated records, and the original rows needing review.

Operations
    1. Identify and remove exact copies when requested.
    2. Find repeated non-null record IDs within each platform.
    3. Consolidate matching records with distinct, complete amount values.
    4. Return unresolved duplicates for review and check final ID uniqueness.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


RECORD_KEY = ["source_platform", "source_record_id"]


def identify_exact_duplicates(df: DataFrame) -> DataFrame:
    """Return identical rows with the number of times each row appears."""
    return (
        df.groupBy(*df.columns)
        .agg(F.count("*").alias("copy_count"))
        .filter(F.col("copy_count") > 1)
    )


def remove_exact_duplicates(df: DataFrame) -> DataFrame:
    """Keep one copy of each identical row."""
    return df.dropDuplicates()


def identify_duplicate_record_ids(df: DataFrame) -> DataFrame:
    """Return repeated non-null record IDs and their counts within each platform."""
    return (
        df.filter(F.col("source_record_id").isNotNull())
        .groupBy(*RECORD_KEY)
        .agg(F.count("*").alias("record_count"))
        .filter(F.col("record_count") > 1)
    )


def consolidate_duplicate_record_ids(
    df: DataFrame,
    amount_columns: list[str],
) -> tuple[DataFrame, DataFrame]:
    """Return retained and consolidated records, then original rows for review."""
    attribute_columns = [
        name
        for name in df.columns
        if name not in RECORD_KEY and name not in amount_columns
    ]

    repeated_keys = identify_duplicate_record_ids(df).select(*RECORD_KEY)
    repeated_rows = df.join(repeated_keys, RECORD_KEY, "left_semi")
    unrepeated_rows = df.join(repeated_keys, RECORD_KEY, "left_anti")

    # Compare all other attributes and compare the amount values as a group.
    attributes = F.struct(*attribute_columns)
    amounts = F.struct(*amount_columns)
    amount_counts = [
        F.count(F.col(name)).alias(f"_count_{name}") for name in amount_columns
    ]
    amount_totals = [
        F.try_sum(F.col(name)).alias(f"_sum_{name}") for name in amount_columns
    ]

    grouped = repeated_rows.groupBy(*RECORD_KEY).agg(
        F.count("*").alias("_row_count"),
        F.countDistinct(attributes).alias("_attribute_versions"),
        F.first(attributes).alias("_attributes"),
        F.countDistinct(amounts).alias("_amount_versions"),
        *amount_counts,
        *amount_totals,
    )

    # Merge only when all attributes agree and each row has a distinct amount tuple.
    row_count = F.col("_row_count")
    can_merge = (
        (F.col("_attribute_versions") == 1)
        & (F.col("_amount_versions") == row_count)
    )

    for name in amount_columns:
        total_name = f"_sum_{name}"
        target_type = df.schema[name].dataType.simpleString()
        grouped = grouped.withColumn(
            name,
            F.expr(f"try_cast(`{total_name}` AS {target_type})"),
        )

        # Every row must have an amount, and the sum must fit the original type.
        can_merge = (
            can_merge
            & (F.col(f"_count_{name}") == row_count)
            & F.col(name).isNotNull()
        )

    approved = grouped.filter(can_merge)
    consolidated = approved.select(
        *RECORD_KEY, "_attributes.*", *amount_columns
    ).select(*df.columns)

    review_rows = repeated_rows.join(
        approved.select(*RECORD_KEY), RECORD_KEY, "left_anti"
    )

    return unrepeated_rows.unionByName(consolidated), review_rows


def validate_record_id_uniqueness(df: DataFrame) -> None:
    """Fail if a non-null record ID still repeats within a platform."""
    if identify_duplicate_record_ids(df).take(1):
        raise ValueError(
            "Silver contains repeated source record IDs within a platform."
        )