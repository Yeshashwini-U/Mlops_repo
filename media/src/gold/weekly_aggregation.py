"""Aggregate validated media spend by day and fiscal week in Media Gold.

Purpose
    Produce weekly media spend in CAD and reconcile it against Silver.
    Support incremental processing for Google Ads while retaining
    full-refresh processing for other media platforms.

Input
    Media Silver Delta table, fiscal calendar configuration,
    and optional ingestion state for incremental processing.

Output
    Gold Delta table containing weekly media spend.

Operations
    1. Aggregate nonzero Silver spend by date, banner, and province.
    2. Assign dates to fiscal weeks.
    3. Aggregate weekly spend and reconcile totals.
    4. Selectively overwrite pending fiscal years for Google Ads.
    5. Retain full-refresh processing for other platforms.
    6. Update ingestion state after successful Gold processing.
    7. Clean up successfully processed staged files.
    8. Maintain execution logs and audit records.
"""

import argparse
from pathlib import Path

import yaml
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from media.src.silver.common.column_standardization import MEDIA_CONFIG
from utils.audit import write_audit
from utils.logger import get_logger
from utils.hashing import calculate_file_hash
from utils.ingestion_tracker import (
    get_ingestion_state,
    get_pending_files,
    mark_success,
)


PIPELINE = "media"
LAYER = "gold"
TASK = "aggregate_meta_spend"
PLATFORM = "Google Ads"
SPEND_KEYS = ("banner", "province")


def aggregate_daily_spend(silver: DataFrame) -> DataFrame:
    """Sum nonzero CAD spend by date, banner, and province."""

    nonzero_spend = silver.filter(F.col("spend_amount") != 0)

    return nonzero_spend.groupBy(
        "spend_date", *SPEND_KEYS
    ).agg(
        F.sum("spend_amount").alias("daily_spend_cad"),
        F.array_sort(
            F.collect_set("campaign_id")
        ).alias("campaign_ids"),
    )


def aggregate_weekly_spend(
    daily: DataFrame,
    config_path: str | Path = MEDIA_CONFIG,
) -> DataFrame:
    """Assign fiscal weeks and sum daily CAD spend within each week."""

    with Path(config_path).open(encoding="utf-8") as config_file:
        fiscal_years = yaml.safe_load(
            config_file
        )["fiscal_calendar"]["years"]

    spend_date = F.col("spend_date")
    week_start = F.col("week_start")
    fiscal_periods = []

    # Use fiscal year boundaries to assign the year and week.
    for period in fiscal_years:

        fiscal_start = F.lit(
            period["start_date"]
        ).cast("date")

        fiscal_end = F.lit(
            period["end_date"]
        ).cast("date")

        fiscal_week = (
            F.floor(
                F.datediff(week_start, fiscal_start) / 7
            ) + 1
        ).cast("int")

        fiscal_periods.append(
            F.when(
                spend_date.between(fiscal_start, fiscal_end),
                F.struct(
                    F.lit(
                        period["fiscal_year"]
                    ).alias("fiscal_year"),
                    fiscal_week.alias("fiscal_week"),
                ),
            )
        )

    # Spark's dayofweek returns 1 for Sunday.
    dated = (
        daily.withColumn(
            "week_start",
            F.date_sub(
                spend_date,
                F.dayofweek(spend_date) - 1,
            ),
        )
        .withColumn(
            "week_end",
            F.date_add(week_start, 6),
        )
        .withColumn(
            "_fiscal_period",
            F.coalesce(*fiscal_periods),
        )
    )

    if dated.filter(
        F.col("_fiscal_period").isNull()
    ).take(1):

        raise ValueError(
            "Daily spend contains a date outside the fiscal calendar."
        )

    # Combine daily campaign lists into a distinct weekly list.
    weekly_campaigns = F.array_sort(
        F.array_distinct(
            F.flatten(
                F.collect_list("campaign_ids")
            )
        )
    )

    return (
        dated.select("*", "_fiscal_period.*")
        .groupBy(
            "fiscal_year",
            "fiscal_week",
            "week_start",
            "week_end",
            *SPEND_KEYS,
        )
        .agg(
            F.sum(
                "daily_spend_cad"
            ).alias("weekly_spend_cad"),
            F.concat_ws(
                ", ", weekly_campaigns
            ).alias("campaign_id"),
        )
    )


def aggregate_and_reconcile(
    silver: DataFrame,
) -> tuple:
    """Aggregate spend and validate reconciliation."""

    daily = aggregate_daily_spend(silver)
    weekly = aggregate_weekly_spend(daily)

    # Daily and weekly totals must match the Silver spend total.
    silver_total = silver.agg(
        F.sum("spend_amount")
    ).first()[0]

    daily_total = daily.agg(
        F.sum("daily_spend_cad")
    ).first()[0]

    weekly_total = weekly.agg(
        F.sum("weekly_spend_cad")
    ).first()[0]

    if silver_total is None or not (
        silver_total == daily_total == weekly_total
    ):

        raise ValueError(
            "Media spend did not reconcile: "
            f"Silver={silver_total}, "
            f"daily={daily_total}, "
            f"weekly={weekly_total}"
        )

    return weekly, weekly_total


def cleanup_successful_files(
    spark: SparkSession,
    state_table: str,
    source_path: str,
    logger,
) -> None:
    """Remove successful staged files while preserving source ADLS."""

    staging_directory = (
        Path(source_path).parent / "google_ads_pending"
    )

    state = get_ingestion_state(
        spark,
        state_table,
        PLATFORM,
    )

    for fiscal_year, record in state.items():

        if record["status"] != "SUCCESS":
            continue

        staged_path = (
            staging_directory
            / f"Google_ads_FY{fiscal_year}.csv"
        )

        if not staged_path.is_file():
            continue

        try:

            # Confirm that the original source is still available
            # and matches the successfully processed checksum.
            source_checksum = calculate_file_hash(
                spark,
                record["source_file"],
            )

            staged_checksum = calculate_file_hash(
                spark,
                str(staged_path),
            )

            if (
                source_checksum != record["checksum"]
                or staged_checksum != record["checksum"]
            ):

                logger.warning(
                    "Cleanup skipped for FY%s due to checksum mismatch",
                    fiscal_year,
                )

                continue

            # Delete only the temporary Bronze copy.
            staged_path.unlink()

            logger.info(
                "Successfully removed staged file: %s",
                staged_path,
            )

        except Exception:

            logger.exception(
                "Bronze cleanup failed for FY%s. "
                "Cleanup can be retried in the next run.",
                fiscal_year,
            )


def run_incremental_gold(
    spark: SparkSession,
    args,
    logger,
) -> tuple:
    """Process only pending Google Ads fiscal years."""

    pending_files = get_pending_files(
        spark,
        args.state_table,
        PLATFORM,
    )

    if not pending_files:

        if not spark.catalog.tableExists(args.gold_table):

            raise RuntimeError(
                "Required Google Ads Gold table is missing."
            )

        # Retry cleanup of successful files if necessary.
        cleanup_successful_files(
            spark,
            args.state_table,
            args.source_path,
            logger,
        )

        message = (
            "No pending Google Ads files. "
            "Gold aggregation skipped."
        )

        return 0, message

    processed_rows = 0
    processed_years = []

    # Rebuild only the fiscal years that Bronze marked as pending.
    for pending_file in pending_files:

        fiscal_year = int(
            pending_file["fiscal_year"]
        )

        logger.info(
            "Starting incremental Gold aggregation for FY%s",
            fiscal_year,
        )

        # Read only the affected fiscal year from Silver.
        silver = (
            spark.table(args.silver_table)
            .filter(
                F.col("fiscal_year") == fiscal_year
            )
        )

        weekly, weekly_total = aggregate_and_reconcile(
            silver
        )

        # Ensure the output belongs only to the affected year.
        if weekly.filter(
            F.col("fiscal_year").isNull()
            | (F.col("fiscal_year") != fiscal_year)
        ).take(1):

            raise ValueError(
                f"Unexpected Gold fiscal year for FY{fiscal_year}"
            )

        if spark.catalog.tableExists(args.gold_table):

            # Replace only the affected fiscal year.
            (
                weekly.write.format("delta")
                .mode("overwrite")
                .option(
                    "replaceWhere",
                    f"fiscal_year = {fiscal_year}",
                )
                .saveAsTable(args.gold_table)
            )

        else:

            # Create the Gold table during the initial load.
            (
                weekly.write.format("delta")
                .mode("errorifexists")
                .saveAsTable(args.gold_table)
            )

        # Verify the saved Gold data before marking SUCCESS.
        saved = (
            spark.table(args.gold_table)
            .filter(
                F.col("fiscal_year") == fiscal_year
            )
        )

        saved_stats = saved.agg(
            F.count("*").alias("row_count"),
            F.sum(
                "weekly_spend_cad"
            ).alias("total_spend"),
        ).first()

        weekly_count = saved_stats["row_count"]
        saved_total = saved_stats["total_spend"]

        if saved_total != weekly_total:

            raise ValueError(
                f"Saved Gold spend mismatch for FY{fiscal_year}: "
                f"Expected={weekly_total}, "
                f"Actual={saved_total}"
            )

        # Mark the file successful only after Gold validation.
        mark_success(
            spark,
            args.state_table,
            PLATFORM,
            pending_file["source_file"],
            fiscal_year,
            pending_file["checksum"],
        )

        processed_rows += weekly_count
        processed_years.append(fiscal_year)

        logger.info(
            "FY%s Gold completed. "
            "Weekly rows=%s, reconciled spend CAD=%s",
            fiscal_year,
            weekly_count,
            weekly_total,
        )

    # Remove temporary copies of successfully processed files.
    cleanup_successful_files(
        spark,
        args.state_table,
        args.source_path,
        logger,
    )

    message = (
        "Incremental Google Ads Gold completed. "
        f"Fiscal years={processed_years}, "
        f"Weekly rows={processed_rows:,}"
    )

    return processed_rows, message


def run_full_refresh_gold(
    spark: SparkSession,
    args,
) -> tuple:
    """Retain existing full-refresh processing."""

    silver = spark.table(args.silver_table)

    weekly, weekly_total = aggregate_and_reconcile(
        silver
    )

    (
        weekly.write.format("delta")
        .mode("overwrite")
        .saveAsTable(args.gold_table)
    )

    weekly_count = spark.table(
        args.gold_table
    ).count()

    message = (
        f"Weekly rows={weekly_count:,}, "
        f"reconciled spend CAD={weekly_total:,.2f}"
    )

    return weekly_count, message


def main() -> None:
    """Run Media Gold with Databricks job parameters."""

    parser = argparse.ArgumentParser(
        description="Aggregate Media spend for Gold."
    )

    parser.add_argument(
        "--silver-table",
        required=True,
        help="Fully qualified input Silver table.",
    )

    parser.add_argument(
        "--gold-table",
        required=True,
        help="Fully qualified target Gold table.",
    )

    parser.add_argument(
        "--audit-table",
        help="Optional fully qualified audit table name.",
    )

    parser.add_argument(
        "--state-table",
        help="Ingestion state table for Google Ads incremental mode.",
    )

    parser.add_argument(
        "--source-path",
        help="Existing Google Ads Bronze CSV path.",
    )

    args = parser.parse_args()

    if args.state_table and not args.source_path:

        parser.error(
            "--source-path is required for incremental processing."
        )

    if args.state_table:

        if (
            args.silver_table.split(".")[-1]
            != "google_ads_clean"
            or args.gold_table.split(".")[-1]
            != "google_ads_weekly_spend"
        ):

            parser.error(
                "Incremental mode is currently supported "
                "only for Google Ads."
            )

    task = (
        "aggregate_google_ads_spend"
        if args.state_table
        else TASK
    )

    logger = get_logger(
        PIPELINE,
        LAYER,
        task,
    )

    spark = (
        SparkSession.builder
        .appName("Media Gold - Weekly Aggregation")
        .getOrCreate()
    )

    try:

        if args.state_table:

            logger.info(
                "Starting Google Ads incremental Gold aggregation"
            )

            weekly_count, message = run_incremental_gold(
                spark,
                args,
                logger,
            )

        else:

            logger.info(
                "Starting Media full-refresh Gold aggregation"
            )

            weekly_count, message = run_full_refresh_gold(
                spark,
                args,
            )

        logger.info("%s", message)

        if args.audit_table:

            write_audit(
                spark,
                args.audit_table,
                PIPELINE,
                LAYER,
                task,
                "SUCCESS",
                weekly_count,
                message,
            )

    except Exception as error:

        logger.exception(
            "Media Gold aggregation failed"
        )

        if args.audit_table:

            try:

                write_audit(
                    spark,
                    args.audit_table,
                    PIPELINE,
                    LAYER,
                    task,
                    "FAILED",
                    0,
                    str(error),
                )

            except Exception:

                logger.exception(
                    "Could not write the Gold failure audit"
                )

        raise

    finally:

        spark.stop()


if __name__ == "__main__":
    main()