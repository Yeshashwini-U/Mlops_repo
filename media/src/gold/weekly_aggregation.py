"""Publish complete fiscal weeks from monthly Silver batches.

Write platform weekly spend as external Delta tables at the configured
Gold ADLS root, replacing only eligible affected weeks.
"""

import argparse
from datetime import timedelta
from functools import reduce

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from utils.audit import write_audit
from utils.logger import get_logger


PIPELINE = "media"
LAYER = "gold"

SOURCE_IDS = (
    "meta",
    "pinterest",
    "google_ads",
    "flyers",
    "radio",
    "tv",
)

SPEND_KEYS = ("banner", "province")

WEEK_KEYS = (
    "fiscal_year",
    "fiscal_week",
    "week_start",
    "week_end",
)

SILVER_READY = (
    "SILVER_READY",
    "WEEKLY_READY",
    "SUCCESS",
)

GOLD_READY = (
    "WEEKLY_READY",
    "SUCCESS",
)


def select_complete_weeks(
    calendar_weeks,
    batch_states,
    source_ids,
    ready_statuses,
    changed_status,
):
    """Return affected weeks for which every required batch is ready."""

    ready = {
        source_id: set()
        for source_id in source_ids
    }

    changed_months = set()

    for row in batch_states:

        if (
            row.source_id not in ready
            or row.bronze_status != "SUCCESS"
        ):
            continue

        if row.processing_status in ready_statuses:
            ready[row.source_id].add(row.batch_key)

        if row.processing_status == changed_status:
            changed_months.add(row.batch_key)

    weeks = []

    for row in calendar_weeks:

        months = set(row.months)

        if months & changed_months and all(
            months <= ready[source_id]
            for source_id in source_ids
        ):
            weeks.append(row.week_start)

    return sorted(set(weeks))


def identify_complete_weeks(
    spark,
    calendar_table,
    state_table,
    source_ids,
    ready_statuses,
    changed_status,
):
    """Resolve affected complete weeks using the existing monthly tracker."""

    calendar_weeks = (
        spark.table(calendar_table)
        .groupBy("week_start")
        .agg(
            F.collect_set("month_key")
            .alias("months")
        )
        .collect()
    )

    batch_states = (
        spark.table(state_table)
        .filter(
            F.col("source_id").isin(*source_ids)
        )
        .select(
            "source_id",
            "batch_key",
            "bronze_status",
            "processing_status",
        )
        .collect()
    )

    return select_complete_weeks(
        calendar_weeks,
        batch_states,
        source_ids,
        ready_statuses,
        changed_status,
    )


def set_processing_status(
    spark,
    state_table,
    source_ids,
    previous,
    status,
):
    """Advance the existing tracker after successful processing."""

    source_filter = ", ".join(
        f"'{source_id}'"
        for source_id in source_ids
    )

    spark.sql(
        f"""
        UPDATE IDENTIFIER(:table_name)

        SET
            processing_status = :status,
            updated_at = current_timestamp()

        WHERE source_id IN ({source_filter})
          AND bronze_status = 'SUCCESS'
          AND processing_status = :previous
        """,
        args={
            "table_name": state_table,
            "status": status,
            "previous": previous,
        },
    )


def replace_weekly_rows(
    spark,
    df,
    table,
    weeks,
    gold_delta_path,
):
    """Write external Gold Delta data, replacing only affected weeks.

    A None week scope is used only for an explicitly requested full reallocation.
    """

    table_name = table.rsplit(".", 1)[-1]
    path = f"{gold_delta_path.rstrip('/')}/{table_name}"

    exists = spark.catalog.tableExists(table)

    if exists:

        # Do not overwrite managed tables or tables registered at another location.
        if spark.catalog.getTable(table).tableType.upper() != "EXTERNAL":
            raise ValueError(
                f"{table} is not an external table. Use a new target."
            )

        location = DeltaTable.forName(
            spark, table
        ).detail().first()["location"]

        if location.rstrip("/") != path.rstrip("/"):
            raise ValueError(
                f"External Gold table location does not match: {table}"
            )

    row_count = df.count()

    writer = (
        df.write.format("delta")
        .option("path", path)
    )

    if not exists:

        writer.mode("errorifexists").saveAsTable(table)

    elif weeks is None:

        # Full reallocation keeps the same registered external location.
        writer.mode("overwrite").saveAsTable(table)

    elif not row_count:

        DeltaTable.forName(spark, table).delete(
            F.col("week_start").isin(*weeks)
        )

    else:

        dates = ", ".join(
            f"DATE '{week.isoformat()}'"
            for week in weeks
        )

        (
            writer.mode("overwrite")
            .option(
                "replaceWhere",
                f"week_start IN ({dates})",
            )
            .saveAsTable(table)
        )

    return row_count


def aggregate_daily_spend(
    silver: DataFrame,
) -> DataFrame:
    """Sum nonzero CAD spend by date, banner and province."""

    return (
        silver.filter(
            F.col("spend_amount") != 0
        )
        .groupBy(
            "spend_date",
            *SPEND_KEYS,
        )
        .agg(
            F.sum("spend_amount")
            .alias("daily_spend_cad"),

            F.array_sort(
                F.collect_set("campaign_id")
            ).alias("campaign_ids"),
        )
    )


def aggregate_weekly_spend(
    daily: DataFrame,
    calendar: DataFrame,
) -> DataFrame:
    """Assign fiscal weeks using the reference calendar."""

    dated = daily.join(
        calendar.select(
            "calendar_date",
            *WEEK_KEYS,
        ),
        daily.spend_date == calendar.calendar_date,
        "left",
    )

    weekly_campaigns = F.array_sort(
        F.array_distinct(
            F.flatten(
                F.collect_list("campaign_ids")
            )
        )
    )

    return (
        dated.groupBy(
            *WEEK_KEYS,
            *SPEND_KEYS,
        )
        .agg(
            F.sum("daily_spend_cad")
            .alias("weekly_spend_cad"),

            F.concat_ws(
                ", ",
                weekly_campaigns,
            ).alias("campaign_id"),
        )
    )


def aggregate_and_reconcile(
    silver,
    calendar,
):
    """Reconcile Silver, daily and weekly spend for eligible weeks."""

    daily = aggregate_daily_spend(silver)

    weekly = aggregate_weekly_spend(
        daily,
        calendar,
    )

    silver_total = silver.agg(
        F.sum("spend_amount")
    ).first()[0] or 0

    daily_total = daily.agg(
        F.sum("daily_spend_cad")
    ).first()[0] or 0

    weekly_total = weekly.agg(
        F.sum("weekly_spend_cad")
    ).first()[0] or 0

    if not silver_total == daily_total == weekly_total:

        raise ValueError(
            "Media spend did not reconcile: "
            f"Silver={silver_total}, "
            f"daily={daily_total}, "
            f"weekly={weekly_total}"
        )

    return weekly, weekly_total


def run_incremental_gold(
    spark,
    args,
    logger,
):
    """Process only affected complete fiscal weeks."""

    pending_months = [
        row.batch_key
        for row in spark.table(args.state_table)
        .filter(
            (F.col("source_id") == args.source)
            & (F.col("bronze_status") == "SUCCESS")
            & (
                F.col("processing_status")
                == "SILVER_READY"
            )
        )
        .select("batch_key")
        .collect()
    ]

    if not pending_months:

        logger.info(
            "No newly ready Silver batches. "
            "Weekly aggregation skipped."
        )

        return 0

    weeks = identify_complete_weeks(
        spark,
        args.calendar_table,
        args.state_table,
        (args.source,),
        SILVER_READY,
        "SILVER_READY",
    )

    logger.info(
        "Affected complete week starts: %s",
        weeks,
    )

    silver = spark.table(args.silver_table)

    calendar = spark.table(args.calendar_table)

    # Read all seven days of affected fiscal weeks.
    date_filter = reduce(
        lambda left, right: left | right,
        (
            F.col("spend_date").between(
                week,
                week + timedelta(days=6),
            )
            for week in weeks
        ),
        F.lit(False),
    )

    # Retain the existing fiscal calendar validation.
    relevant_dates = silver.filter(
        (F.col("spend_amount") != 0)
        & (
            date_filter
            | F.date_format(
                "spend_date",
                "yyyy_MM",
            ).isin(*pending_months)
        )
    )

    if relevant_dates.join(
        calendar.select(
            F.col("calendar_date")
            .alias("spend_date")
        ),
        "spend_date",
        "left_anti",
    ).take(1):

        raise ValueError(
            "Daily spend contains a date "
            "outside the fiscal calendar."
        )

    row_count = 0

    if weeks:

        weekly, weekly_total = aggregate_and_reconcile(
            silver.filter(date_filter),
            calendar,
        )

        row_count = replace_weekly_rows(
            spark,
            weekly,
            args.gold_table,
            weeks,
            args.gold_delta_path,
        )

        saved = (
            spark.table(args.gold_table)
            .filter(
                F.col("week_start").isin(*weeks)
            )
        )

        saved_total = saved.agg(
            F.sum("weekly_spend_cad")
        ).first()[0] or 0

        if saved_total != weekly_total:

            raise ValueError(
                "Saved Gold spend mismatch: "
                f"Expected={weekly_total}, "
                f"Actual={saved_total}"
            )

        logger.info(
            "Reconciled weekly spend CAD=%s; rows=%s",
            weekly_total,
            row_count,
        )

    else:

        logger.info(
            "No affected complete weeks. "
            "Incomplete weeks remain in Silver."
        )

    set_processing_status(
        spark,
        args.state_table,
        (args.source,),
        "SILVER_READY",
        "WEEKLY_READY",
    )

    return row_count


def main():

    parser = argparse.ArgumentParser(
        description=__doc__
    )

    parser.add_argument(
        "--source",
        choices=SOURCE_IDS,
        required=True,
    )

    parser.add_argument(
        "--silver-table",
        required=True,
    )

    parser.add_argument(
        "--gold-table",
        required=True,
    )

    parser.add_argument(
        "--gold-delta-path",
        required=True,
    )

    parser.add_argument(
        "--calendar-table",
        default="test_geo.reference.fiscal_calendar",
    )

    parser.add_argument(
        "--state-table",
        required=True,
    )

    parser.add_argument(
        "--audit-table",
    )

    args = parser.parse_args()

    task = f"aggregate_{args.source}_spend"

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

        logger.info(
            "Starting monthly incremental Gold for %s",
            args.source,
        )

        logger.info(
            "External Gold Delta root: %s",
            args.gold_delta_path,
        )

        row_count = run_incremental_gold(
            spark,
            args,
            logger,
        )

        message = (
            "Weekly aggregation completed. "
            f"Rows published={row_count}"
        )

        logger.info(message)

        if args.audit_table:

            write_audit(
                spark,
                args.audit_table,
                PIPELINE,
                LAYER,
                task,
                "SUCCESS",
                row_count,
                message,
            )

    except Exception as error:

        logger.exception(
            "Weekly aggregation failed"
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
                    "Could not write failure audit"
                )

        raise

    finally:

        spark.stop()


if __name__ == "__main__":
    main()