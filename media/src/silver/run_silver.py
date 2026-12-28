"""
PURPOSE:
    Run monthly incremental Silver processing for any of the six media
    platforms using their existing cleaning functions.

INPUTS:
    1. Monthly incremental ingestion tracker and Bronze CSV files.
    2. Campaign master and province-banner reference tables.
    3. Fiscal calendar and media.yml standardization rules.

OUTPUTS:
    1. External Silver Delta table.
    2. External quarantine Delta table.

OPERATIONS:
    1. Identify successfully ingested batches awaiting Silver processing.
    2. Read the corresponding Bronze file.
    3. Pass the expected batch month into shared cleaning and quarantine.
    4. Replace only the affected monthly records.
    5. Mark the batch SILVER_READY after both writes succeed.
    6. Log processing stages and audit the final task outcome.

The six existing platform-specific transformation files remain unchanged.
"""

import argparse
from importlib import import_module

import yaml

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from media.src.silver.common.common_cleaning import read_media_csv
from media.src.silver.common.column_standardization import MEDIA_CONFIG

from utils.audit import write_audit
from utils.logger import get_logger


PIPELINE = "media"
LAYER = "silver"

SOURCE_IDS = (
    "meta",
    "pinterest",
    "google_ads",
    "flyers",
    "radio",
    "tv",
)


def read_pending_batches(
    spark,
    state_table,
    source,
):
    """Select successfully ingested batches awaiting Silver processing."""

    return (
        spark.table(state_table)
        .filter(
            (F.col("source_id") == source)
            & (F.col("bronze_status") == "SUCCESS")
            & (F.col("processing_status") == "PENDING")
        )
        .select(
            "batch_key",
            "bronze_file",
            "checksum",
        )
        .orderBy("batch_key")
        .collect()
    )


def check_external_target(
    spark,
    table,
    path,
):
    """Protect existing managed or annual tables from replacement."""

    if spark.catalog.tableExists(table):

        metadata = spark.catalog.getTable(table)

        if metadata.tableType.upper() != "EXTERNAL":
            raise ValueError(
                f"{table} is not an external table. "
                "Use a new external target."
            )

        detail = DeltaTable.forName(
            spark,
            table,
        ).detail().first()

        if detail["location"].rstrip("/") != path.rstrip("/"):
            raise ValueError(
                f"External table location does not match: {table}"
            )

        if "source_batch_key" not in spark.table(table).columns:
            raise ValueError(
                f"{table} requires monthly migration. "
                "Use a new external target."
            )


def write_month(
    spark,
    df,
    table,
    path,
    batch,
    row_count,
    partition=False,
):
    """Create an external Delta table or replace one monthly batch."""

    # Create the external table during the initial execution.
    if not spark.catalog.tableExists(table):

        writer = (
            df.write.format("delta")
            .mode("errorifexists")
            .option("path", path)
        )

        if partition:
            writer = writer.partitionBy("fiscal_year")

        writer.saveAsTable(table)

    # Replace only the affected month.
    elif row_count:

        (
            df.write.format("delta")
            .mode("overwrite")
            .option(
                "replaceWhere",
                f"source_batch_key = '{batch}'",
            )
            .saveAsTable(table)
        )

    # Remove outdated records if a corrected batch contains no rows.
    else:

        DeltaTable.forName(
            spark,
            table,
        ).delete(
            F.col("source_batch_key") == batch
        )


def mark_silver_ready(
    spark,
    state_table,
    source,
    batch,
):
    """Update the tracker after successfully processing a monthly batch."""

    spark.sql(
        """
        UPDATE IDENTIFIER(:table_name)
        SET processing_status = 'SILVER_READY',
            updated_at = current_timestamp()
        WHERE source_id = :source
          AND batch_key = :batch_key
          AND checksum = :checksum
          AND bronze_status = 'SUCCESS'
          AND processing_status = 'PENDING'
        """,
        args={
            "table_name": state_table,
            "source": source,
            "batch_key": batch.batch_key,
            "checksum": batch.checksum,
        },
    )


def run_silver(
    spark,
    args,
    logger,
):
    """Execute the existing cleaning function for the selected media source."""

    # Load the corresponding platform transformation.
    module = import_module(
        f"media.src.silver.media_transformation.{args.source}"
    )

    clean = getattr(
        module,
        f"clean_{args.source}",
    )

    expected_columns = getattr(
        module,
        f"{args.source.upper()}_COLUMNS",
    )

    logger.info(
        "Loaded cleaning module for %s",
        args.source,
    )

    # Identify monthly batches awaiting Silver processing.
    pending = read_pending_batches(
        spark,
        args.state_table,
        args.source,
    )

    if not pending:

        logger.info(
            "No pending monthly batches; Silver processing skipped"
        )

        return 0, 0

    logger.info(
        "Found %s pending monthly batches",
        len(pending),
    )

    # Ensure the existing fiscal configuration covers pending batches.
    pending_months = [
        batch.batch_key
        for batch in pending
    ]

    calendar_periods = (
        spark.table(args.calendar_table)
        .filter(
            F.col("month_key").isin(*pending_months)
        )
        .select(
            "month_key",
            "fiscal_year",
        )
        .distinct()
        .collect()
    )

    with MEDIA_CONFIG.open(encoding="utf-8") as config_file:
        config = yaml.safe_load(config_file)

    configured_years = {
        year["fiscal_year"]
        for year in config["fiscal_calendar"]["years"]
    }

    covered_months = {
        row.month_key
        for row in calendar_periods
    }

    missing_years = {
        row.fiscal_year
        for row in calendar_periods
    } - configured_years

    if set(pending_months) - covered_months or missing_years:

        raise ValueError(
            "Extend the fiscal calendar or Silver fiscal-year/FX "
            f"configuration before processing: "
            f"missing years={sorted(missing_years)}, "
            f"missing months={sorted(set(pending_months) - covered_months)}"
        )

    # Protect existing external tables.
    check_external_target(
        spark,
        args.silver_table,
        args.silver_path,
    )

    check_external_target(
        spark,
        args.quarantine_table,
        args.quarantine_path,
    )

    logger.info(
        "Reading campaign and province-banner references"
    )

    campaign_master = spark.table(
        args.campaign_table
    )

    province_banner = spark.table(
        args.province_banner_table
    )

    silver_total = 0
    quarantine_total = 0

    for batch in pending:

        month = batch.batch_key

        logger.info(
            "Processing %s monthly batch %s",
            args.source,
            month,
        )

        # Read the exact Bronze file recorded in the ingestion tracker.
        raw = read_media_csv(
            spark,
            batch.bronze_file,
            expected_columns,
            platform=module.PLATFORM,
        )

        logger.info(
            "Read Bronze file %s",
            batch.bronze_file,
        )

        # Attach the expected month before cleaning and quarantine.
        raw = raw.withColumn(
            "source_batch_key",
            F.lit(month),
        )

        # Reuse the existing platform-specific cleaning function.
        silver, quarantine = clean(
            raw,
            campaign_master,
            province_banner,
        )

        logger.info(
            "Cleaning completed for batch %s",
            month,
        )

        # Retain the source month and preserve the existing column order.
        silver = (
            silver.drop("source_batch_key")
            .withColumn(
                "source_batch_key",
                F.lit(month),
            )
            .cache()
        )

        quarantine = (
            quarantine.drop("source_batch_key")
            .withColumn(
                "source_batch_key",
                F.lit(month),
            )
            .cache()
        )

        try:

            silver_count = silver.count()

            quarantine_count = quarantine.count()

            # Protect Silver from any records that bypass month quarantine.
            if silver.filter(
                F.date_format("spend_date", "yyyy_MM") != month
            ).take(1):

                raise ValueError(
                    f"Valid spend dates fall outside monthly batch {month}"
                )

            # Retain the existing Google Ads empty-Silver check.
            if (
                args.source == "google_ads"
                and not silver_count
                and quarantine_count
            ):

                raise ValueError(
                    f"No valid Google Ads Silver rows in batch {month}"
                )

            # Preserve record ID uniqueness across historical batches.
            if (
                spark.catalog.tableExists(args.silver_table)
                and silver_count
            ):

                keys = [
                    "source_platform",
                    "source_record_id",
                ]

                historical = (
                    spark.table(args.silver_table)
                    .filter(
                        F.col("source_batch_key") != month
                    )
                    .select(*keys)
                )

                if silver.select(*keys).join(
                    historical,
                    keys,
                    "inner",
                ).take(1):

                    raise ValueError(
                        f"Record IDs already exist in another batch: {month}"
                    )

            # Write accepted Silver records.
            logger.info(
                "Writing %s Silver rows for %s to %s",
                silver_count,
                month,
                args.silver_table,
            )

            write_month(
                spark,
                silver,
                args.silver_table,
                args.silver_path,
                month,
                silver_count,
                partition=True,
            )

            # Write rejected records with their quarantine reasons.
            logger.info(
                "Writing %s quarantine rows for %s to %s",
                quarantine_count,
                month,
                args.quarantine_table,
            )

            write_month(
                spark,
                quarantine,
                args.quarantine_table,
                args.quarantine_path,
                month,
                quarantine_count,
            )

            # Update the tracker after both tables are written.
            mark_silver_ready(
                spark,
                args.state_table,
                args.source,
                batch,
            )

            logger.info(
                "Batch %s marked SILVER_READY",
                month,
            )

            silver_total += silver_count

            quarantine_total += quarantine_count

        finally:

            silver.unpersist()

            quarantine.unpersist()

    return silver_total, quarantine_total


def main():
    """Run incremental Silver using Databricks workflow parameters."""

    parser = argparse.ArgumentParser(
        description=__doc__
    )

    parser.add_argument(
        "--source",
        choices=SOURCE_IDS,
        required=True,
    )

    parser.add_argument(
        "--state-table",
        required=True,
    )

    parser.add_argument(
        "--calendar-table",
        default="test_geo.reference.fiscal_calendar",
    )

    parser.add_argument(
        "--campaign-table",
        required=True,
    )

    parser.add_argument(
        "--province-banner-table",
        required=True,
    )

    parser.add_argument(
        "--silver-table",
        required=True,
    )

    parser.add_argument(
        "--silver-path",
        required=True,
    )

    parser.add_argument(
        "--quarantine-table",
        required=True,
    )

    parser.add_argument(
        "--quarantine-path",
        required=True,
    )

    parser.add_argument(
        "--audit-table",
    )

    args = parser.parse_args()

    task = f"clean_{args.source}"

    logger = get_logger(
        PIPELINE,
        LAYER,
        task,
    )

    spark = SparkSession.builder.appName(
        f"Media Silver - {args.source}"
    ).getOrCreate()

    try:

        logger.info(
            "Starting monthly incremental Silver for %s",
            args.source,
        )

        spark.conf.set(
            "spark.sql.legacy.timeParserPolicy",
            "CORRECTED",
        )

        silver_count, quarantine_count = run_silver(
            spark,
            args,
            logger,
        )

        message = (
            f"Silver rows={silver_count:,}, "
            f"quarantine rows={quarantine_count:,}"
        )

        logger.info(message)

        # Audit successful task execution.
        if args.audit_table:

            write_audit(
                spark,
                args.audit_table,
                PIPELINE,
                LAYER,
                task,
                "SUCCESS",
                silver_count,
                message,
            )

    except Exception as error:

        logger.exception(
            "Silver processing failed for %s",
            args.source,
        )

        # Audit failure without masking the original exception.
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
                    "Could not write failure audit"
                )

        raise

    finally:

        spark.stop()


if __name__ == "__main__":
    main()