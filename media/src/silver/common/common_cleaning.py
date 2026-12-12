"""Clean text formatting shared by all media platforms in Silver.

Purpose
    Apply consistent text cleanup before platform-specific rules run.

Input
    A PySpark DataFrame containing media records.

Output
    A PySpark DataFrame with the same column names and order.
    The cleanup applies to top-level string columns.

Operations
    1. Replace tabs and line breaks with spaces and remove other controls.
    2. Trim edge whitespace and collapse repeated ordinary spaces.
    3. Convert blanks and missing-value markers to Spark nulls.
"""

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StringType


# Include Unicode whitespace, such as non-breaking spaces, when trimming.
EDGE_WHITESPACE = r"(?U)^\s+|\s+$"
NULL_TOKENS = ("n/a", "null", "none")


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