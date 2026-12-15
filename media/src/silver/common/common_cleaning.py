"""Read media data from Bronze and apply shared text cleanup in Silver.

Purpose
    Load raw media records from Bronze and clean text consistently before
    platform-specific rules run.

Input
    A Bronze External CSV Table, CSV file, or PySpark DataFrame
    containing media records.

Output
    Raw fields as strings and standardized text values.

Operations
    1. Read Bronze data and validate column names and order.
    2. Replace tabs and line breaks with spaces and remove other controls.
    3. Trim edge whitespace and collapse repeated ordinary spaces.
    4. Convert blanks and missing-value markers to Spark nulls.
"""

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType


# Include Unicode whitespace, such as non-breaking spaces, when trimming.
EDGE_WHITESPACE = r"(?U)^\s+|\s+$"
NULL_TOKENS = ("n/a", "null", "none")


def read_media_csv(
    spark: SparkSession,
    source_path: str,
    expected_columns: tuple[str, ...],
    *,
    platform: str,
    encoding: str = "windows-1252",
) -> DataFrame:
    """Read a media CSV as strings and validate its header."""

    records = (
        spark.read.option("header", True)
        .option("inferSchema", False)
        .option("encoding", encoding)
        .option("escape", '"')
        .option("mode", "FAILFAST")
        .csv(source_path)
    )

    if tuple(records.columns) != expected_columns:
        raise ValueError(
            f"Unexpected {platform} CSV header at {source_path}. "
            f"Expected {list(expected_columns)}, found {records.columns}."
        )

    return records.repartition(8)


def read_media_table(
    spark: SparkSession,
    bronze_table: str,
    expected_columns: tuple[str, ...],
    *,
    platform: str,
) -> DataFrame:
    """Read a Bronze External CSV Table and validate its columns."""

    records = spark.table(bronze_table)

    if tuple(records.columns) != expected_columns:
        raise ValueError(
            f"Unexpected {platform} columns in {bronze_table}. "
            f"Expected {list(expected_columns)}, found {records.columns}."
        )

    return records.repartition(8)


def strip_controls(column: Column) -> Column:
    """Replace tabs and line breaks with spaces and remove other controls."""
    spaced = F.regexp_replace(column, r"[\t\n\r]", " ")
    return F.regexp_replace(spaced, r"\p{Cc}", "")


def trim_edges(column: Column) -> Column:
    """Remove leading and trailing whitespace."""
    return F.regexp_replace(column, EDGE_WHITESPACE, "")


def collapse_spaces(column: Column) -> Column:
    """Replace repeated ordinary spaces with a single space."""
    return F.regexp_replace(column, r" {2,}", " ")


def null_tokens(column: Column) -> Column:
    """Convert blanks and whole-value missing markers to Spark nulls."""
    is_missing = (column == "") | F.lower(column).isin(*NULL_TOKENS)
    return F.when(is_missing, F.lit(None).cast("string")).otherwise(column)


def clean_common_fields(dataframe: DataFrame) -> DataFrame:
    """Apply the shared cleanup in a single DataFrame selection."""
    columns = []

    for field in dataframe.schema.fields:
        # Quote the name so Spark treats dots and backticks as literal characters.
        escaped_name = field.name.replace("`", "``")
        column = F.col(f"`{escaped_name}`")

        if isinstance(field.dataType, StringType):
            column = strip_controls(column)
            column = trim_edges(column)
            column = collapse_spaces(column)
            column = null_tokens(column).alias(field.name)

        columns.append(column)

    return dataframe.select(*columns)