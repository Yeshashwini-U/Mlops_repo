"""Validate the Media Silver schemas and consolidated Gold output.

Purpose
    Check that each platform's Silver schema and the consolidated weekly
    Gold output meet the Media pipeline's expected contracts.

Input
    A clean Silver DataFrame or the consolidated media_weekly_spend
    table in Unity Catalog.

Execution
    Run Gold validation as a read-only Databricks Python script task
    after consolidation.

Checks
    1. Verify the expected Silver column names and data types by platform.
    2. Verify the exact Gold schema, including column order.
    3. Check required values, Sunday-to-Saturday weeks, and positive spend.
    4. Confirm all six platforms are present and the weekly key is unique.
"""

import argparse

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


COMMON_TYPES = {
    "source_record_id": "string",
    "campaign_id": "string",
    "campaign_name": "string",
    "spend_date": "date",
    "province": "string",
    "banner": "string",
    "currency_code": "string",
    "source_platform": "string",
    "spend_amount": "decimal(18,2)",
}

PLATFORM_TYPES = {
    "Meta": {},
    "Pinterest": {},
    "Google Ads": {},
    "Flyers": {
        "currency_before_fx": "string",
        "distribution_type": "string",
        "copies_distributed": "bigint",
        "distribution_cost": "decimal(18,2)",
        "printing_cost": "decimal(18,2)",
    },
    "TV": {
        "currency_before_fx": "string",
        "tv_network": "string",
        "spots_aired": "bigint",
        "gross_media_cost": "decimal(18,2)",
        "net_media_cost": "decimal(18,2)",
    },
    "Radio": {
        "currency_before_fx": "string",
        "radio_station": "string",
        "ad_duration_seconds": "bigint",
        "spots_aired": "bigint",
        "gross_media_cost": "decimal(18,2)",
        "net_media_cost": "decimal(18,2)",
    },
}

GOLD_TYPES = {
    "source_platform": "string",
    "fiscal_year": "int",
    "fiscal_week": "int",
    "week_start": "date",
    "week_end": "date",
    "banner": "string",
    "province": "string",
    "weekly_spend_cad": "decimal(38,2)",
    "campaign_id": "string",
}

# Each row represents one platform, week, banner, and province.
GOLD_KEY = ("source_platform", "week_start", "banner", "province")


def expected_silver_types(platform: str) -> dict[str, str]:
    """Return the shared and platform-specific Silver column types."""
    if platform not in PLATFORM_TYPES:
        raise ValueError(f"Unsupported media platform: {platform}")

    return COMMON_TYPES | PLATFORM_TYPES[platform]


def validate_silver_schema(df: DataFrame, platform: str) -> None:
    """Raise if a Silver column is missing, extra, duplicated, or mistyped."""
    expected_types = expected_silver_types(platform)
    column_names = df.columns

    if len(column_names) != len(set(column_names)):
        raise ValueError(f"{platform} Silver contains duplicate column names.")

    actual_types = {
        field.name: field.dataType.simpleString() for field in df.schema.fields
    }

    missing_columns = sorted(expected_types.keys() - actual_types.keys())
    extra_columns = sorted(actual_types.keys() - expected_types.keys())
    shared_columns = sorted(expected_types.keys() & actual_types.keys())

    issues = []
    if missing_columns:
        issues.append(f"missing columns {missing_columns}")
    if extra_columns:
        issues.append(f"unexpected columns {extra_columns}")

    for name in shared_columns:
        expected_type = expected_types[name]
        actual_type = actual_types[name]
        if actual_type != expected_type:
            issues.append(f"{name} expected {expected_type}, got {actual_type}")

    if issues:
        raise ValueError(f"{platform} Silver schema mismatch: " + "; ".join(issues))


def validate_media_gold(df: DataFrame) -> None:
    """Check the consolidated schema, values, platform coverage, and weekly key."""
    actual_schema = [
        (field.name, field.dataType.simpleString()) for field in df.schema.fields
    ]
    expected_schema = list(GOLD_TYPES.items())

    if actual_schema != expected_schema:
        raise ValueError(f"Unexpected consolidated Gold schema: {actual_schema}")

    # Check the weekly value rules, then include all required fields.
    invalid_row = (
        ~F.col("source_platform").isin(*PLATFORM_TYPES)
        | (F.col("fiscal_week") < 1)
        | (F.dayofweek("week_start") != 1)
        | (F.datediff("week_end", "week_start") != 6)
        | (F.col("weekly_spend_cad") <= 0)
    )

    for name, data_type in GOLD_TYPES.items():
        column = F.col(name)
        invalid_row = invalid_row | column.isNull()
        if data_type == "string":
            invalid_row = invalid_row | (F.trim(column) == "")

    if df.filter(invalid_row).take(1):
        raise ValueError("Consolidated Gold contains missing or invalid values")

    # The value check limits the distinct labels to the six known platforms.
    present_platforms = {
        row.source_platform
        for row in df.select("source_platform").distinct().collect()
    }
    missing_platforms = sorted(set(PLATFORM_TYPES) - present_platforms)

    if missing_platforms:
        raise ValueError(f"Consolidated Gold is missing platforms: {missing_platforms}")

    duplicate_keys = df.groupBy(*GOLD_KEY).count().filter(F.col("count") > 1)
    if duplicate_keys.take(1):
        raise ValueError(f"Consolidated Gold has duplicate rows at grain {GOLD_KEY}")


def main() -> None:
    """Validate the consolidated Gold table in the configured catalog."""
    parser = argparse.ArgumentParser(description="Validate consolidated Media Gold.")
    parser.add_argument(
        "--catalog",
        required=True,
        help="Catalog containing the consolidated media_weekly_spend Gold table.",
    )
    args = parser.parse_args()

    spark = SparkSession.builder.appName("Validate Media Gold").getOrCreate()
    try:
        table_name = f"{args.catalog}.gold.media_weekly_spend"
        validate_media_gold(spark.table(table_name))
        print(f"Media Gold validation PASSED for {table_name}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()