"""Consolidate weekly Gold media spend across all six platforms.

Purpose
    Publish one weekly media spend table for downstream processing.

Input
    The weekly Gold tables for Meta, Pinterest, Google Ads, Flyers, Radio,
    and TV in the configured Databricks catalog.

Output
    The media_weekly_spend Gold Delta table with a source_platform column
    and the weekly spend fields from each platform.

Operations
    1. Read the weekly Gold table for each platform.
    2. Tag each row with its source platform and select the shared columns.
    3. Combine the six tables, overwrite the consolidated table, and report
       the saved row count.
"""

import argparse
from functools import reduce

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


WEEKLY_TABLES = (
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


def consolidate_weekly_spend(spark: SparkSession, catalog: str) -> DataFrame:
    """Combine the weekly tables while preserving each platform's rows."""
    gold_schema = f"{catalog}.gold"
    platform_outputs = [
        spark.table(f"{gold_schema}.{table_name}").select(
            F.lit(platform).alias("source_platform"),
            *WEEKLY_COLUMNS,
        )
        for platform, table_name in WEEKLY_TABLES
    ]

    # Align columns by name and preserve all upstream row occurrences.
    return reduce(DataFrame.unionByName, platform_outputs)


def main() -> None:
    """Run consolidation for the catalog supplied by the Databricks job."""
    parser = argparse.ArgumentParser(description="Consolidate weekly Media Gold spend.")
    parser.add_argument(
        "--catalog",
        required=True,
        help="Catalog containing the platform and consolidated Gold tables.",
    )
    args = parser.parse_args()

    spark = SparkSession.builder.appName("Consolidate weekly media spend").getOrCreate()
    output_table = f"{args.catalog}.gold.media_weekly_spend"

    try:
        consolidated = consolidate_weekly_spend(spark, args.catalog)
        consolidated.write.format("delta").mode("overwrite").saveAsTable(output_table)

        row_count = spark.table(output_table).count()
        print(f"Saved {row_count:,} rows to {output_table}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()