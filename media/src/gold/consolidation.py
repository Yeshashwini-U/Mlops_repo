"""
PURPOSE:
    Consolidate complete fiscal-week spend from all six media platforms
    into a common external Gold Delta table for store-level spend allocation.

INPUTS:
    1. Platform weekly Gold tables: Meta, Pinterest, Google Ads,
       Flyers, Radio and TV.
    2. Reference fiscal calendar: reference.fiscal_calendar.
    3. Existing monthly incremental ingestion tracker.

OUTPUT:
    <catalog>.<gold_schema>.media_weekly_spend

PROCESSING LOGIC:
    1. Use the fiscal calendar and tracker to identify affected weeks
       for which all six platforms have completed weekly Gold processing.
    2. Read only the selected weeks from each platform's Gold table.
    3. Add the media_platform column and combine the records using unionByName.
    4. Selectively replace affected weeks in the consolidated Delta table,
       preserving all unaffected historical records.
    5. Skip consolidation when no complete affected weeks are available.

INCREMENTAL STATE:
    Keep batches in WEEKLY_READY until spend allocation and CSV publication
    succeed. This preserves the processing scope for downstream retries.

LOGGING AND AUDITING:
    Log the selected weeks, source tables, target writes and errors.
    Record the final SUCCESS or FAILED outcome and written row count
    in the configured pipeline audit table.

DOWNSTREAM:
    The consolidated Gold table is consumed by spend_allocation.py.
"""

import argparse
from functools import reduce

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from media.src.gold.weekly_aggregation import (
    SOURCE_IDS,
    GOLD_READY,
    identify_complete_weeks,
    replace_weekly_rows,
)
from utils.audit import write_audit
from utils.logger import get_logger


PIPELINE = "media"
LAYER = "gold"
TASK = "consolidate_weekly_spend"

WEEKLY_TABLES = (
    ("Meta", "meta_weekly_spend"),
    ("Pinterest", "pintrest_weekly_spend"),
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
    gold_schema: str,
    weeks,
    logger,
) -> DataFrame:
    """Combine affected complete weeks while retaining platform labels."""

    qualified_schema = f"{catalog}.{gold_schema}"

    # Read affected weeks from each platform.
    platform_outputs = []

    for platform, table_name in WEEKLY_TABLES:

        table = f"{qualified_schema}.{table_name}"

        logger.info(
            "Reading %s weekly spend from %s",
            platform,
            table,
        )

        platform_outputs.append(
            spark.table(table)
            .filter(F.col("week_start").isin(*weeks))
            .select(
                F.lit(platform).alias("media_platform"),
                *WEEKLY_COLUMNS,
            )
        )

    return reduce(DataFrame.unionByName, platform_outputs)


def main():

    parser = argparse.ArgumentParser(description=__doc__)

    parser.add_argument("--catalog", required=True)
    parser.add_argument("--gold-schema", required=True)
    parser.add_argument("--gold-delta-path", required=True)

    parser.add_argument(
        "--calendar-table",
        default="test_geo.reference.fiscal_calendar",
    )

    parser.add_argument("--state-table", required=True)
    parser.add_argument("--audit-table")

    args = parser.parse_args()

    logger = get_logger(PIPELINE, LAYER, TASK)

    spark = SparkSession.builder.appName(
        "Consolidate weekly media spend"
    ).getOrCreate()

    output_table = (
        f"{args.catalog}.{args.gold_schema}.media_weekly_spend"
    )

    try:

        logger.info(
            "Starting incremental consolidation into %s",
            output_table,
        )

        logger.info(
            "External Gold Delta root: %s",
            args.gold_delta_path,
        )

        # Identify complete weeks ready across all six platforms.
        weeks = identify_complete_weeks(
            spark,
            args.calendar_table,
            args.state_table,
            SOURCE_IDS,
            GOLD_READY,
            "WEEKLY_READY",
        )

        logger.info(
            "Complete affected weeks (%s): %s",
            len(weeks),
            weeks,
        )

        row_count = 0

        if weeks:

            consolidated = consolidate_weekly_spend(
                spark,
                args.catalog,
                args.gold_schema,
                weeks,
                logger,
            )

            # Replace affected weeks without overwriting historical records.
            logger.info(
                "Writing affected fiscal weeks to %s",
                output_table,
            )

            row_count = replace_weekly_rows(
                spark,
                consolidated,
                output_table,
                weeks,
                args.gold_delta_path,
            )

            message = (
                f"Consolidated {row_count:,} rows "
                f"across {len(weeks)} affected weeks"
            )

        else:

            message = (
                "No affected complete weeks; consolidation skipped"
            )

        logger.info(message)

        # Record the final consolidation outcome.
        if args.audit_table:

            write_audit(
                spark,
                args.audit_table,
                PIPELINE,
                LAYER,
                TASK,
                "SUCCESS",
                row_count,
                message,
            )

        # WEEKLY_READY remains until allocation and CSV publication finish.

    except Exception as error:

        logger.exception("Consolidation failed")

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
                    "Could not write failure audit"
                )

        raise

    finally:

        spark.stop()


if __name__ == "__main__":
    main()