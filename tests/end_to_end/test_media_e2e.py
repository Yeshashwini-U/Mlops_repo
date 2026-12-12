"""Verify that Media consolidation preserves all six weekly Gold outputs.

Purpose
    Check that the consolidated Gold table contains exactly the weekly
    records from the six platform tables, including duplicate occurrences.

Input
    The six platform weekly Gold tables and the consolidated
    media_weekly_spend table in the configured Databricks catalog.

Execution
    Run after Gold validation as a read-only Databricks Python script task.

Checks
    1. Tag each upstream row with its source platform and combine the inputs.
    2. Check for upstream rows missing from the consolidated table.
    3. Check for extra or changed rows in the consolidated table.
"""

import argparse
from functools import reduce

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


PLATFORM_TABLES = (
    ("Meta", "meta_weekly_spend"),
    ("Pinterest", "pinterest_weekly_spend"),
    ("Google Ads", "google_ads_weekly_spend"),
    ("Flyers", "flyers_weekly_spend"),
    ("Radio", "radio_weekly_spend"),
    ("TV", "tv_weekly_spend"),
)

WEEKLY_COLUMNS = (
    "fiscal_year",
    "fiscal_week",
    "week_start",
    "week_end",
    "banner",
    "province",
    "weekly_spend_cad",
    "campaign_id",
)


def validate_media_end_to_end(spark: SparkSession, catalog: str) -> None:
    """Raise an error if the consolidated rows differ from the upstream rows."""
    gold_schema = f"{catalog}.gold"

    platform_outputs = [
        spark.table(f"{gold_schema}.{table_name}").select(
            F.lit(platform).alias("source_platform"),
            *WEEKLY_COLUMNS,
        )
        for platform, table_name in PLATFORM_TABLES
    ]
    expected = reduce(DataFrame.unionByName, platform_outputs)

    actual = spark.table(f"{gold_schema}.media_weekly_spend").select(
        "source_platform",
        *WEEKLY_COLUMNS,
    )

    # exceptAll compares columns by position and preserves duplicate occurrences.
    if expected.exceptAll(actual).take(1):
        raise ValueError("Consolidated Gold is missing upstream weekly rows")

    if actual.exceptAll(expected).take(1):
        raise ValueError("Consolidated Gold contains extra or changed weekly rows")


def main() -> None:
    """Run the validation for the catalog supplied by the Databricks job."""
    parser = argparse.ArgumentParser(description="Validate consolidated Media Gold.")
    parser.add_argument(
        "--catalog",
        required=True,
        help="Catalog containing the platform and consolidated Gold tables.",
    )
    args = parser.parse_args()

    spark = SparkSession.builder.appName("Media end-to-end validation").getOrCreate()
    try:
        validate_media_end_to_end(spark, args.catalog)
        print("Media end-to-end validation PASSED")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()