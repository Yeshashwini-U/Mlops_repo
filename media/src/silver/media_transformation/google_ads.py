"""Clean Google Ads records and write the Silver and quarantine Delta tables.

Purpose
    Prepare Google Ads media spend for downstream processing and retain
    records that require review.

Input
    The raw Google Ads CSV in a Unity Catalog volume, the campaign master
    table, and the province-banner reference table.

Output
    A Silver Delta table with valid Google Ads records and a quarantine
    Delta table with rejected records and their reasons.

Operations
    1. Remove exact copies, clean text, and standardize column names.
    2. Standardize dates and spend, validate reference values, and convert to CAD.
    3. Separate invalid rows and resolve repeated source record IDs.
    4. Overwrite both target tables, log their row counts, and audit the run
       when an audit table is configured.
"""

import argparse

from pyspark.sql import DataFrame, SparkSession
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
TASK = "clean_google_ads"
PLATFORM = "Google Ads"

GOOGLE_ADS_COLUMNS = (
    "google_ads_record_id_PK_SK",
    "campaign_id_NK",
    "campaign_name",
    "report_date",
    "province_name",
    "amount_spent",
    "currency_code",
    "retail_banner",
)


def clean_google_ads(
    df: DataFrame,
    campaign_master: DataFrame,
    province_banner: DataFrame,
) -> tuple[DataFrame, DataFrame]:
    """Return valid Silver records and Google Ads records needing review."""
    amount_columns = ["spend_amount"]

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

    # Parse spend, apply defaults, and convert eligible amounts to CAD.
    checked = standardize_amounts(checked, PLATFORM)
    checked = apply_spend_rules(checked, amount_columns)
    checked = convert_spend_to_cad(checked)

    silver, quarantine = split_quarantine(
        checked, [*standardized.columns, "fiscal_year"]
    )

    # Resolve repeated IDs among valid rows and send conflicts to quarantine.
    silver, duplicate_conflicts = consolidate_duplicate_record_ids(
        silver, amount_columns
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
    """Run Google Ads Silver with the parameters supplied by the Databricks job."""
    parser = argparse.ArgumentParser(description="Run the Google Ads Silver task.")
    parser.add_argument(
        "--source-path",
        required=True,
        help="Path to the original Google Ads CSV in the Unity Catalog volume.",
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
        help="Fully qualified target table for valid Google Ads records.",
    )
    parser.add_argument(
        "--quarantine-table",
        required=True,
        help="Fully qualified target table for Google Ads records needing review.",
    )
    parser.add_argument(
        "--audit-table",
        help="Optional fully qualified audit table name.",
    )
    args = parser.parse_args()

    logger = get_logger(PIPELINE, LAYER, TASK)
    spark = SparkSession.builder.appName("Media Silver - Google Ads").getOrCreate()

    try:
        logger.info("Starting Google Ads Silver cleaning")
        spark.conf.set("spark.sql.legacy.timeParserPolicy", "CORRECTED")

        raw = read_media_csv(spark, args.source_path, GOOGLE_ADS_COLUMNS, platform=PLATFORM)
        campaign_master = spark.table(args.campaign_table)
        province_banner = spark.table(args.province_banner_table)

        silver, quarantine = clean_google_ads(raw, campaign_master, province_banner)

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
        logger.exception("Google Ads Silver task failed")

        if args.audit_table:
            # Preserve the original task error if the failure audit also fails.
            try:
                write_audit(
                    spark, args.audit_table, PIPELINE, LAYER, TASK,
                    "FAILED", 0, str(error),
                )
            except Exception:
                logger.exception("Could not write the Google Ads Silver failure audit")

        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    main()