"""Clean Radio records and write the Silver and quarantine Delta tables.

Purpose
    Prepare Radio media spend for downstream processing and retain
    records that require review.

Input
    The raw Radio CSV in a Unity Catalog volume, the campaign master
    table, and the province-banner reference table.

Output
    A Silver Delta table with valid Radio records and a quarantine Delta
    table with rejected records and their reasons.

Operations
    1. Remove exact copies, clean text, and standardize columns and dates.
    2. Match campaign, province, and banner values against reference tables.
    3. Parse Radio metrics and costs, derive net spend, and convert it to CAD.
    4. Separate invalid rows and resolve repeated source record IDs.
    5. Overwrite both target tables, log their row counts, and audit the run
       when an audit table is configured.
"""

import argparse

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from media.src.silver.common.common_cleaning import (
    clean_common_fields,
    read_media_csv,
)
from media.src.silver.common.column_standardization import (
    standardize_campaign_names,
    standardize_campaigns,
    standardize_columns,
    standardize_province_banner,
    validate_province_banner_pair,
)
from media.src.silver.common.value_standardization import (
    apply_spend_rules,
    convert_spend_to_cad,
    standardize_amounts,
    standardize_values,
)
from media.src.silver.common.duplicate_handling import (
    consolidate_duplicate_record_ids,
    remove_exact_duplicates,
    validate_record_id_uniqueness,
)
from media.src.silver.quarantine.quarantine_handler import split_quarantine
from utils.audit import write_audit
from utils.logger import get_logger


PIPELINE = "media"
LAYER = "silver"
TASK = "clean_radio"
PLATFORM = "Radio"
SPOTS_PLACEHOLDER = 99

RADIO_COLUMNS = (
    "radio_record_id_PK_SK",
    "campaign_id_NK",
    "campaign_name",
    "broadcast_date",
    "province_name",
    "radio_station",
    "ad_duration_seconds",
    "spots_aired",
    "gross_media_cost",
    "net_media_cost",
    "retail_banner",
    "currency_code",
)

def _parse_positive_integer(df: DataFrame, field: str) -> DataFrame:
    """Parse signed whole numbers and keep the source text for validation."""
    raw_field = f"{field}_raw"
    raw_value = F.col(raw_field)

    return df.withColumnRenamed(field, raw_field).withColumn(
        field,
        F.when(
            raw_value.rlike(r"^[+-]?[0-9]+$"),
            F.expr(f"try_cast(`{raw_field}` AS BIGINT)"),
        ),
    )


def _positive_integer_reason(field: str) -> Column:
    """Return the quarantine reason when a positive integer is required."""
    raw_value = F.col(f"{field}_raw")
    value = F.col(field)

    return (
        F.when(raw_value.isNull(), f"{field}_missing")
        .when(value.isNull(), f"{field}_invalid")
        .when(value < 0, f"{field}_negative")
        .when(value == 0, f"{field}_zero")
    )


def clean_radio(
    df: DataFrame,
    campaign_master: DataFrame,
    province_banner: DataFrame,
) -> tuple[DataFrame, DataFrame]:
    """Return valid Silver records and Radio records needing review."""
    cost_columns = ["gross_media_cost", "net_media_cost"]

    # Remove exact source copies before cleaning changes the text values.
    cleaned = remove_exact_duplicates(df)
    cleaned = clean_common_fields(cleaned)
    standardized = standardize_columns(cleaned, PLATFORM)

    # Parse dates and check campaign, province, and banner values.
    checked = standardize_values(standardized)
    checked = standardize_campaigns(checked, campaign_master)
    checked = standardize_campaign_names(checked, campaign_master)
    checked = standardize_province_banner(checked, province_banner)
    checked = validate_province_banner_pair(checked, province_banner)

    # Parse Radio metrics and costs, then flag negative costs.
    checked = _parse_positive_integer(checked, "ad_duration_seconds")
    checked = _parse_positive_integer(checked, "spots_aired")
    checked = standardize_amounts(checked, PLATFORM)
    checked = apply_spend_rules(checked, [])  # Fill currency only.

    for field in cost_columns:
        status_field = f"{field}_status"
        checked = checked.withColumn(
            status_field,
            F.when(F.col(field) < 0, "negative").otherwise(F.col(status_field)),
        )

    # Use nonnegative net cost unless it exceeds a nonnegative gross cost.
    gross_cost = F.col("gross_media_cost")
    net_cost = F.col("net_media_cost")
    net_exceeds_gross = (gross_cost >= 0) & (net_cost > gross_cost)
    valid_net_cost = (net_cost >= 0) & ~F.coalesce(net_exceeds_gross, F.lit(False))

    checked = checked.withColumn("spend_amount", F.when(valid_net_cost, net_cost))
    checked = convert_spend_to_cad(checked)

    # Add Radio-specific checks to the shared quarantine rules.
    silver_columns = [
        *standardized.columns,
        "currency_before_fx",
        "spend_amount",
        "fiscal_year",
    ]
    radio_reasons = (
        F.when(F.col("radio_station").isNull(), "radio_station_missing"),
        _positive_integer_reason("ad_duration_seconds"),
        _positive_integer_reason("spots_aired"),
        F.when(F.col("spots_aired") == SPOTS_PLACEHOLDER, "spots_aired_placeholder"),
        F.when(F.col("net_media_cost_status") == "missing", "net_media_cost_missing"),
        F.when(net_exceeds_gross, "net_exceeds_gross"),
    )
    silver, quarantine = split_quarantine(
        checked,
        silver_columns,
        additional_reasons=radio_reasons,
    )

    # Resolve repeated IDs among valid rows and send conflicts to quarantine.
    silver, duplicate_conflicts = consolidate_duplicate_record_ids(
        silver, [*cost_columns, "spend_amount"]
    )
    duplicate_conflicts = duplicate_conflicts.withColumn(
        "quarantine_reasons",
        F.array(F.lit("duplicate_record_id_review")),
    )
    quarantine = quarantine.unionByName(
        duplicate_conflicts,
        allowMissingColumns=True,
    )

    validate_record_id_uniqueness(silver)
    return silver, quarantine


def main() -> None:
    """Run Radio Silver with the parameters supplied by the Databricks job."""
    parser = argparse.ArgumentParser(description="Run the Radio Silver task.")
    parser.add_argument(
        "--source-path",
        required=True,
        help="Path to the original Radio CSV in the Unity Catalog volume.",
    )
    parser.add_argument(
        "--campaign-table",
        required=True,
        help="Fully qualified campaign master table name.",
    )
    parser.add_argument(
        "--province-banner-table",
        required=True,
        help="Fully qualified province-banner reference table name.",
    )
    parser.add_argument(
        "--silver-table",
        required=True,
        help="Fully qualified target table for valid Radio records.",
    )
    parser.add_argument(
        "--quarantine-table",
        required=True,
        help="Fully qualified target table for Radio records needing review.",
    )
    parser.add_argument(
        "--audit-table",
        help="Optional fully qualified audit table name.",
    )
    args = parser.parse_args()

    logger = get_logger(PIPELINE, LAYER, TASK)
    spark = SparkSession.builder.appName("Media Silver - Radio").getOrCreate()

    try:
        logger.info("Starting Radio Silver cleaning")
        spark.conf.set("spark.sql.legacy.timeParserPolicy", "CORRECTED")

        raw = read_media_csv(spark, args.source_path, RADIO_COLUMNS, platform=PLATFORM)
        campaign_master = spark.table(args.campaign_table)
        province_banner = spark.table(args.province_banner_table)

        silver, quarantine = clean_radio(raw, campaign_master, province_banner)

        # Refresh both output tables for this run.
        (
            silver.write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .partitionBy("fiscal_year")
            .saveAsTable(args.silver_table)
        )
        quarantine.write.format("delta").mode("overwrite").saveAsTable(
            args.quarantine_table
        )

        # Count the saved rows for logging and auditing.
        silver_count = spark.table(args.silver_table).count()
        quarantine_count = spark.table(args.quarantine_table).count()
        message = f"Silver rows={silver_count:,}, quarantine rows={quarantine_count:,}"
        logger.info("%s", message)

        if args.audit_table:
            write_audit(
                spark, args.audit_table, PIPELINE, LAYER, TASK,
                "SUCCESS", silver_count, message,
            )

    except Exception as error:
        logger.exception("Radio Silver task failed")

        if args.audit_table:
            # Preserve the original task error if the failure audit also fails.
            try:
                write_audit(
                    spark, args.audit_table, PIPELINE, LAYER, TASK,
                    "FAILED", 0, str(error),
                )
            except Exception:
                logger.exception("Could not write the Radio Silver failure audit")

        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    main()