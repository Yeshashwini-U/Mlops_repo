"""
PURPOSE:
    Allocate consolidated weekly media spend to eligible stores using
    province, banner and geography store weights, and publish the final
    store-level spend as CSV to ADLS Gen2.

INPUTS:
    1. Consolidated weekly media spend Gold Delta table.
    2. Geography store-weight CSV containing store_id, province_name,
       banner and store_weight.
    3. Reference fiscal calendar and monthly incremental ingestion tracker.

OUTPUTS:
    1. Store-level allocated spend external Gold Delta table.
    2. Complete historical Gold CSV snapshot in the configured ADLS path.

PROCESSING LOGIC:
    1. Identify the affected complete weeks using the same scope as consolidation.
    2. Read only the selected weekly spend records and the geography weights.
    3. Match media rows to eligible stores by normalized province and banner.
    4. Allocate spend proportionally using store weights, distributing leftover
       cents by largest remainder and store ID to preserve exact totals.
    5. Reconcile allocated store spend against the original weekly spend.
    6. Selectively replace affected weeks in the Gold Delta table, preserving
       unaffected historical records.
    7. Export the complete Gold result to ADLS as CSV.
    8. Skip normal allocation when no affected complete weeks are available.

GEOGRAPHY CHANGES:
    The optional --full-reallocation flag recalculates all published weeks
    when geography weights change.

INCREMENTAL STATE:
    Mark WEEKLY_READY batches as SUCCESS only after the downstream work
    for currently eligible weeks succeeds. Deferred weeks become eligible
    when the missing monthly batch arrives.

LOGGING AND AUDITING:
    Log the selected weeks, geography input, allocation, reconciliation,
    Gold write, CSV publication, state update and errors.
    Record the final SUCCESS or FAILED outcome and written row count
    in the configured pipeline audit table.
"""

import argparse

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from media.src.gold.weekly_aggregation import (
    SOURCE_IDS,
    GOLD_READY,
    identify_complete_weeks,
    replace_weekly_rows,
    set_processing_status,
)
from utils.audit import write_audit
from utils.logger import get_logger


PIPELINE = "media"
LAYER = "gold"
TASK = "allocate_weekly_spend"

WEEKLY_KEYS = (
    "media_platform",
    "fiscal_year",
    "fiscal_week",
    "week_start",
    "week_end",
    "province",
    "banner",
    "campaign_id",
)

JOIN_KEYS = (
    "_province_key",
    "_banner_key",
)


def allocate_weekly_spend(
    media: DataFrame,
    geography: DataFrame,
) -> DataFrame:
    """Allocate each media row to eligible stores and preserve its exact cents."""

    media = media.select(
        *WEEKLY_KEYS,
        "weekly_spend_cad",
        F.lower(F.trim("province")).alias("_province_key"),
        F.lower(F.trim("banner")).alias("_banner_key"),
        (F.col("weekly_spend_cad") * 100)
        .cast("decimal(18,0)")
        .alias("_cents"),
    )

    stores = geography.select(
        "store_id",
        F.lower(F.trim("province_name")).alias("_province_key"),
        F.lower(F.trim("banner")).alias("_banner_key"),
        (F.col("store_weight").cast("decimal(18,9)") * 1000000000)
        .cast("decimal(18,0)")
        .alias("_weight"),
    )

    if stores.isEmpty():

        raise ValueError(
            "Geography input must contain rows"
        )

    if media.filter(
        F.col("_cents").isNull()
        | (F.col("_cents") < 0)
        | (F.col("weekly_spend_cad") != F.col("_cents") / 100)
    ).take(1):

        raise ValueError(
            "Weekly spend must be nonnegative and expressed in whole cents"
        )

    if stores.filter(
        F.col("store_id").isNull()
        | (F.trim("store_id") == "")
        | F.col("_weight").isNull()
        | (F.col("_weight") <= 0)
        | F.col("_province_key").isNull()
        | (F.col("_province_key") == "")
        | F.col("_banner_key").isNull()
        | (F.col("_banner_key") == "")
    ).take(1):

        raise ValueError(
            "Every store requires an ID, province, banner and positive weight"
        )

    if stores.groupBy("store_id").count().filter("count > 1").take(1):

        raise ValueError(
            "Geography contains duplicate store IDs"
        )

    if media.groupBy(*WEEKLY_KEYS).count().filter("count > 1").take(1):

        raise ValueError(
            "Media contains duplicate weekly keys"
        )

    # Identify province and banner combinations with no eligible stores.
    unmatched = (
        media.join(
            stores.select(*JOIN_KEYS).distinct(),
            list(JOIN_KEYS),
            "left_anti",
        )
        .groupBy("province", "banner")
        .agg(
            F.count("*").alias("weekly_rows"),
            F.sum("weekly_spend_cad").alias("spend_cad"),
        )
        .orderBy(
            F.desc("spend_cad"),
            "province",
            "banner",
        )
        .take(10)
    )

    if unmatched:

        raise ValueError(
            f"Weekly spend has no eligible stores. First 10 pairs: {unmatched}"
        )

    group = Window.partitionBy(*JOIN_KEYS)

    weekly_row = Window.partitionBy(*WEEKLY_KEYS)

    remainder_order = weekly_row.orderBy(
        F.desc("_remainder"),
        "store_id",
    )

    stores = stores.withColumn(
        "_weight_total",
        F.sum("_weight").over(group),
    )

    allocation = (
        media.join(stores, list(JOIN_KEYS), "inner")
        .withColumn(
            "_numerator",
            F.col("_cents") * F.col("_weight"),
        )
        .withColumn(
            "_base_cents",
            F.expr("_numerator DIV _weight_total"),
        )
        .withColumn(
            "_remainder",
            F.expr("_numerator % _weight_total"),
        )
        .withColumn(
            "_unassigned",
            F.col("_cents")
            - F.sum("_base_cents").over(weekly_row),
        )
        .withColumn(
            "_rank",
            F.row_number().over(remainder_order),
        )
    )

    # Distribute leftover cents using the largest remainder method.
    store_cents = F.col("_base_cents") + F.when(
        F.col("_rank") <= F.col("_unassigned"),
        1,
    ).otherwise(0)

    return allocation.select(
        *WEEKLY_KEYS,
        "store_id",
        "weekly_spend_cad",
        (store_cents / F.lit("100").cast("decimal(3,0)"))
        .cast("decimal(20,2)")
        .alias("allocated_spend_cad"),
    )


def main() -> None:

    parser = argparse.ArgumentParser(description=__doc__)

    parser.add_argument("--media-table", required=True)
    parser.add_argument("--geography-path", required=True)
    parser.add_argument("--output-table", required=True)
    parser.add_argument("--gold-delta-path", required=True)
    parser.add_argument("--gold-adls-path", required=True)

    parser.add_argument(
        "--calendar-table",
        default="test_geo.reference.fiscal_calendar",
    )

    parser.add_argument("--state-table", required=True)
    parser.add_argument("--audit-table")

    parser.add_argument(
        "--full-reallocation",
        action="store_true",
        help="Reallocate all published weeks when geography weights change.",
    )

    args = parser.parse_args()

    if args.output_table.lower() == args.media_table.lower():

        parser.error(
            "Choose a separate output table"
        )

    # Prevent CSV overwrite from touching Gold Delta storage.
    delta_root = args.gold_delta_path.rstrip("/")
    csv_path = args.gold_adls_path.rstrip("/")

    if (
        delta_root == csv_path
        or csv_path.startswith(delta_root + "/")
        or delta_root.startswith(csv_path + "/")
    ):

        parser.error(
            "Gold Delta and published CSV paths must not overlap"
        )

    logger = get_logger(
        PIPELINE,
        LAYER,
        TASK,
    )

    spark = SparkSession.builder.appName(
        "Allocate weekly media spend"
    ).getOrCreate()

    try:

        logger.info(
            "Starting incremental store spend allocation"
        )

        logger.info(
            "External Gold Delta root: %s",
            args.gold_delta_path,
        )

        # Use the same affected week scope as consolidation.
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

        if weeks or args.full_reallocation:

            scope = (
                "all published weeks"
                if args.full_reallocation
                else f"{len(weeks)} affected weeks"
            )

            logger.info(
                "Reading %s from %s",
                scope,
                args.media_table,
            )

            media = spark.table(args.media_table)

            # Restrict allocation to affected complete weeks.
            if not args.full_reallocation:

                media = media.filter(
                    F.col("week_start").isin(*weeks)
                )

            logger.info(
                "Reading geography weights from %s",
                args.geography_path,
            )

            geography = (
                spark.read
                .option("header", "true")
                .csv(args.geography_path)
            )

            logger.info(
                "Allocating spend to stores for %s",
                scope,
            )

            allocation = allocate_weekly_spend(
                media,
                geography,
            ).cache()

            try:

                # Reconcile allocated store spend against weekly media spend.
                mismatches = (
                    allocation.groupBy(*WEEKLY_KEYS)
                    .agg(
                        F.sum("allocated_spend_cad").alias("allocated"),
                        F.max("weekly_spend_cad").alias("expected"),
                    )
                    .filter("allocated <> expected")
                    .take(1)
                )

                if mismatches:

                    raise ValueError(
                        f"Store allocations did not reconcile: {mismatches[0]}"
                    )

                logger.info(
                    "Store spend reconciliation passed"
                )

                output = allocation.drop("weekly_spend_cad")

                logger.info(
                    "Writing allocations for %s to %s",
                    scope,
                    args.output_table,
                )

                # Replace affected weeks or deliberately reallocate all published weeks.
                row_count = replace_weekly_rows(
                    spark,
                    output,
                    args.output_table,
                    None if args.full_reallocation else weeks,
                    args.gold_delta_path,
                )

                logger.info(
                    "Allocated rows saved: %s",
                    row_count,
                )

                # Publish the complete CSV snapshot, including historical records.
                logger.info(
                    "Publishing complete Gold CSV snapshot to %s",
                    args.gold_adls_path,
                )

                (
                    spark.table(args.output_table)
                    .write.format("csv")
                    .mode("overwrite")
                    .option("header", "true")
                    .save(args.gold_adls_path)
                )

                logger.info(
                    "Published Gold CSV to %s",
                    args.gold_adls_path,
                )

            finally:

                allocation.unpersist()

            message = (
                f"Store allocation completed for {scope}; "
                f"rows written={row_count:,}"
            )

        else:

            message = (
                "No affected complete weeks; allocation skipped"
            )

        # Mark monthly batches successful only after downstream processing.
        set_processing_status(
            spark,
            args.state_table,
            SOURCE_IDS,
            "WEEKLY_READY",
            "SUCCESS",
        )

        logger.info(
            "Monthly processing state updated to SUCCESS"
        )

        logger.info(message)

        # Record the final allocation and publication outcome.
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

    except Exception as error:

        logger.exception(
            "Store allocation failed"
        )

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