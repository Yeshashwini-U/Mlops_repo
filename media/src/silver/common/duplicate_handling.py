"""Identify, consolidate, and validate duplicate media records."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


RECORD_KEY = ["source_platform", "source_record_id"]


def identify_exact_duplicates(df: DataFrame) -> DataFrame:
    """Return identical source rows that occur more than once."""
    return (
        df.groupBy(*df.columns)
        .agg(F.count("*").alias("copy_count"))
        .filter(F.col("copy_count") > 1)
    )


def remove_exact_duplicates(df: DataFrame) -> DataFrame:
    """Keep one copy of each identical source row."""
    return df.dropDuplicates()


def identify_duplicate_record_ids(df: DataFrame) -> DataFrame:
    """Return repeated non-null record IDs within each platform."""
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
    """Return consolidated records and the original rows that need review."""
    attributes = [
        name
        for name in df.columns
        if name not in RECORD_KEY and name not in amount_columns
    ]

    repeated_keys = identify_duplicate_record_ids(df).select(*RECORD_KEY)
    repeated_rows = df.join(repeated_keys, RECORD_KEY, "left_semi")
    single_rows = df.join(repeated_keys, RECORD_KEY, "left_anti")

    amount_counts = [
        F.count(F.col(name)).alias(f"_count_{name}")
        for name in amount_columns
    ]
    amount_sums = [
        F.try_sum(F.col(name)).alias(f"_sum_{name}")
        for name in amount_columns
    ]

    grouped = repeated_rows.groupBy(*RECORD_KEY).agg(
        F.count("*").alias("_row_count"),
        F.countDistinct(F.struct(*attributes)).alias("_attribute_versions"),
        F.first(F.struct(*attributes)).alias("_attributes"),
        F.countDistinct(F.struct(*amount_columns)).alias("_amount_versions"),
        *amount_counts,
        *amount_sums,
    )

    # Every row must agree on its identifying attributes and have distinct spend.
    can_merge = (
        (F.col("_attribute_versions") == 1)
        & (F.col("_amount_versions") == F.col("_row_count"))
    )

    for name in amount_columns:
        target_type = df.schema[name].dataType.simpleString()
        grouped = grouped.withColumn(
            name,
            F.expr(f"try_cast(`_sum_{name}` AS {target_type})"),
        )

        # Missing amounts and totals that exceed the target type need review.
        can_merge = (
            can_merge
            & (F.col(f"_count_{name}") == F.col("_row_count"))
            & F.col(name).isNotNull()
        )

    approved = grouped.filter(can_merge)
    consolidated = approved.select(
        *RECORD_KEY, "_attributes.*", *amount_columns
    ).select(*df.columns)

    review_rows = repeated_rows.join(
        approved.select(*RECORD_KEY), RECORD_KEY, "left_anti"
    )
    return single_rows.unionByName(consolidated), review_rows


def validate_record_id_uniqueness(df: DataFrame) -> None:
    """Fail if a non-null record ID repeats within a Silver platform."""
    if identify_duplicate_record_ids(df).take(1):
        raise ValueError(
            "Silver contains repeated source record IDs within a platform."
        )