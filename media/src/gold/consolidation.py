"""Consolidate weekly Gold media spend across all six platforms."""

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


def consolidate_weekly_spend(
    spark: SparkSession,
    catalog: str,
) -> DataFrame:
    """Stack the weekly tables and retain each row's source platform."""
    weekly_frames = [
        spark.table(f"{catalog}.gold.{table_name}").select(
            F.lit(platform).alias("source_platform"),
            *WEEKLY_COLUMNS,
        )
        for platform, table_name in WEEKLY_TABLES
    ]

    return reduce(DataFrame.unionByName, weekly_frames)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--catalog", required=True)
    args = parser.parse_args()

    spark = SparkSession.builder.appName("Consolidate weekly media spend").getOrCreate()
    output_table = f"{args.catalog}.gold.media_weekly_spend"

    try:
        consolidated = consolidate_weekly_spend(spark, args.catalog)
        consolidated.write.format("delta").mode("overwrite").saveAsTable(output_table)
        print(f"Saved {spark.table(output_table).count():,} rows to {output_table}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
    