"""Clean text formatting shared by all media platforms."""

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StringType


# (?U) includes Unicode whitespace, such as non-breaking spaces.
EDGE_WHITESPACE = r"(?U)^\s+|\s+$"
NULL_TOKENS = ("n/a", "null", "none")


def strip_controls(column: Column) -> Column:
    """Replace tabs and line breaks with spaces and drop other controls."""
    spaced = F.regexp_replace(column, r"[\t\n\r]", " ")
    return F.regexp_replace(spaced, r"\p{Cc}", "")


def trim_edges(column: Column) -> Column:
    """Remove leading and trailing whitespace."""
    return F.regexp_replace(column, EDGE_WHITESPACE, "")


def collapse_spaces(column: Column) -> Column:
    """Replace repeated ordinary spaces with one space."""
    return F.regexp_replace(column, r" {2,}", " ")


def null_tokens(column: Column) -> Column:
    """Convert blanks and whole-value missing markers to Spark nulls."""
    is_missing = (column == "") | F.lower(column).isin(*NULL_TOKENS)
    return F.when(is_missing, F.lit(None).cast("string")).otherwise(column)


def clean_common_fields(dataframe: DataFrame) -> DataFrame:
    """Apply the shared formatting rules to each string column."""
    columns = []

    for field in dataframe.schema.fields:
        escaped_name = field.name.replace("`", "``")
        source = F.col(f"`{escaped_name}`")

        if isinstance(field.dataType, StringType):
            text = strip_controls(source)
            text = trim_edges(text)
            text = collapse_spaces(text)
            columns.append(null_tokens(text).alias(field.name))
        else:
            columns.append(source)

    return dataframe.select(*columns)