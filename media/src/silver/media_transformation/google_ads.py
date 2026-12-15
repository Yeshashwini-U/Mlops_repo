"""Incrementally clean Google Ads records and write Silver and quarantine tables.

Purpose
    Process only pending Google Ads fiscal-year files and retain
    previously processed historical data.

Input
    Persistent Bronze External CSV Table, ingestion state,
    campaign master, and province-banner reference tables.

Output
    Incrementally updated Silver and quarantine Delta tables.

Operations
    1. Retrieve pending files from the ingestion tracker.
    2. Read and clean each pending fiscal-year CSV.
    3. Apply existing validation and duplicate-handling rules.
    4. Selectively overwrite the affected fiscal year.
    5. Retain historical Silver and quarantine records.
    6. Maintain execution logs and audit records.
"""

import argparse

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from media.src.silver.common.common_cleaning import clean_common_fields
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
from utils.ingestion_tracker import get_pending_files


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
    """Run incremental Google Ads Silver processing."""

    parser = argparse.ArgumentParser(
        description="Run incremental Google Ads Silver processing."
    )

    parser.add_argument(
        "--bronze-table",
        required=True,
        help="Fully qualified Google Ads Bronze External CSV Table.",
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
        help="Fully qualified target Silver table.",
    )

    parser.add_argument(
        "--quarantine-table",
        required=True,
        help="Fully qualified quarantine table.",
    )

    parser.add_argument(
        "--state-table",
        required=True,
        help="Fully qualified ingestion state control table.",
    )

    parser.add_argument(
        "--audit-table",
        help="Optional fully qualified audit table name.",
    )

    args = parser.parse_args()

    logger = get_logger(PIPELINE, LAYER, TASK)

    spark = (
        SparkSession.builder
        .appName("Media Silver - Google Ads")
        .getOrCreate()
    )

    try:

        logger.info("Starting Google Ads incremental Silver processing")

        spark.conf.set(
            "spark.sql.legacy.timeParserPolicy",
            "CORRECTED",
        )

        # Retrieve files requiring incremental processing.
        pending_files = get_pending_files(
            spark,
            args.state_table,
            PLATFORM,
        )

        # No incoming changes is a successful no-op.
        if not pending_files:

            if not spark.catalog.tableExists(args.silver_table):
                raise RuntimeError("Required Google Ads Silver table is missing.")

            if not spark.catalog.tableExists(args.quarantine_table):
                raise RuntimeError("Required Google Ads quarantine table is missing.")

            message = "No pending Google Ads files. Silver processing skipped."

            logger.info("%s", message)

            if args.audit_table:
                write_audit(
                    spark,
                    args.audit_table,
                    PIPELINE,
                    LAYER,
                    TASK,
                    "SUCCESS",
                    0,
                    message,
                )

            return

        # Protect historical quarantine data from an unsafe schema migration.
        if spark.catalog.tableExists(args.quarantine_table):

            if "source_batch_year" not in spark.table(
                args.quarantine_table
            ).columns:

                raise RuntimeError(
                    "Existing quarantine table requires migration "
                    "to the source_batch_year schema."
                )

        campaign_master = spark.table(args.campaign_table)
        province_banner = spark.table(args.province_banner_table)

        processed_rows = 0
        processed_quarantine_rows = 0
        processed_years = []

        for pending_file in pending_files:

            fiscal_year = int(pending_file["fiscal_year"])

            logger.info(
                "Starting incremental Silver processing for FY%s",
                fiscal_year,
            )

            # Read only the pending fiscal-year CSV from the Bronze table.
            raw = spark.table(args.bronze_table).filter(
                F.col("_metadata.file_name") == f"Google_ads_FY{fiscal_year}.csv"
            )

            if tuple(raw.columns) != GOOGLE_ADS_COLUMNS:
                raise ValueError(
                    f"Unexpected {PLATFORM} CSV header in {args.bronze_table}. "
                    f"Expected {list(GOOGLE_ADS_COLUMNS)}, found {raw.columns}."
                )

            raw = raw.repartition(8)

            silver, quarantine = clean_google_ads(
                raw,
                campaign_master,
                province_banner,
            )

            # Reject files containing records assigned to another fiscal year.
            for dataframe in (silver, quarantine):

                if dataframe.filter(
                    F.col("fiscal_year").isNotNull()
                    & (F.col("fiscal_year") != fiscal_year)
                ).take(1):

                    raise ValueError(
                        f"Unexpected fiscal-year records in FY{fiscal_year} file."
                    )

            # Protect existing data against an empty replacement.
            if not silver.take(1):

                raise ValueError(
                    f"No valid Silver records found for FY{fiscal_year}."
                )

            # Retain batch identity even when the original date is invalid.
            quarantine = quarantine.withColumn(
                "source_batch_year",
                F.lit(fiscal_year).cast("int"),
            )

            silver_count = silver.count()
            quarantine_count = quarantine.count()

            if spark.catalog.tableExists(args.silver_table):

                # Preserve source record ID uniqueness across fiscal years.
                historical_ids = (
                    spark.table(args.silver_table)
                    .filter(F.col("fiscal_year") != fiscal_year)
                    .select("source_platform", "source_record_id")
                )

                duplicate_ids = (
                    silver.select("source_platform", "source_record_id")
                    .join(
                        historical_ids,
                        ["source_platform", "source_record_id"],
                        "inner",
                    )
                )

                if duplicate_ids.take(1):
                    raise ValueError(
                        f"FY{fiscal_year} contains record IDs "
                        "already present in another fiscal year."
                    )

                # Replace only the affected fiscal year.
                (
                    silver.write.format("delta")
                    .mode("overwrite")
                    .option(
                        "replaceWhere",
                        f"fiscal_year = {fiscal_year}",
                    )
                    .saveAsTable(args.silver_table)
                )

            else:

                # Create the partitioned table during the initial load.
                (
                    silver.write.format("delta")
                    .mode("errorifexists")
                    .partitionBy("fiscal_year")
                    .saveAsTable(args.silver_table)
                )

            if spark.catalog.tableExists(args.quarantine_table):

                # Retain quarantine records from other batches.
                (
                    quarantine.write.format("delta")
                    .mode("overwrite")
                    .option(
                        "replaceWhere",
                        f"source_batch_year = {fiscal_year}",
                    )
                    .saveAsTable(args.quarantine_table)
                )

            else:

                (
                    quarantine.write.format("delta")
                    .mode("errorifexists")
                    .saveAsTable(args.quarantine_table)
                )

            processed_rows += silver_count
            processed_quarantine_rows += quarantine_count
            processed_years.append(fiscal_year)

            logger.info(
                "FY%s completed: Silver rows=%s, quarantine rows=%s",
                fiscal_year,
                silver_count,
                quarantine_count,
            )

        message = (
            f"Incremental Silver processing completed. "
            f"Fiscal years={processed_years}, "
            f"Silver rows={processed_rows:,}, "
            f"quarantine rows={processed_quarantine_rows:,}"
        )

        logger.info("%s", message)

        if args.audit_table:

            write_audit(
                spark,
                args.audit_table,
                PIPELINE,
                LAYER,
                TASK,
                "SUCCESS",
                processed_rows,
                message,
            )

    except Exception as error:

        logger.exception("Google Ads Silver task failed")

        if args.audit_table:

            try:

                write_audit(
                    spark,
                    args.audit_table,
                    PIPELINE,
                    LAYER,
                    TASK,
                    "FAILED",
                    0,
                    str(error),
                )

            except Exception:

                logger.exception(
                    "Could not write the Google Ads Silver failure audit"
                )

        raise

    finally:

        spark.stop()


if __name__ == "__main__":
    main()