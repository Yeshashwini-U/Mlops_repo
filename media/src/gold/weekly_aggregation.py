"""Aggregate validated Meta spend by day and fiscal week in Media Gold.

Purpose
    Produce weekly Meta spend in CAD and reconcile it against Silver.

Input
    The Meta Silver Delta table and fiscal year boundaries in config/media.yml.

Output
    A Gold Delta table with one row per fiscal week, banner, and province.
    Each row contains the total CAD spend and a sorted list of campaign IDs
    stored as comma-separated text.

Operations
    1. Aggregate nonzero Silver spend by date, banner, and province.
    2. Assign each date to a Sunday-to-Saturday fiscal week.
    3. Aggregate weekly spend and reconcile the Silver, daily, and weekly totals.
    4. Overwrite the Gold table, log the result, and audit the run if configured.
"""

import argparse
from pathlib import Path

import yaml
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from media.src.silver.common.column_standardization import MEDIA_CONFIG
from utils.audit import write_audit
from utils.logger import get_logger


PIPELINE = "media"
LAYER = "gold"
TASK = "aggregate_meta_spend"
SPEND_KEYS = ("banner", "province")


def aggregate_daily_spend(silver: DataFrame) -> DataFrame:
    """Sum nonzero CAD spend by date, banner, and province."""
    nonzero_spend = silver.filter(F.col("spend_amount") != 0)

    return nonzero_spend.groupBy("spend_date", *SPEND_KEYS).agg(
        F.sum("spend_amount").alias("daily_spend_cad"),
        F.array_sort(F.collect_set("campaign_id")).alias("campaign_ids"),
    )


def aggregate_weekly_spend(
    daily: DataFrame,
    config_path: str | Path = MEDIA_CONFIG,
) -> DataFrame:
    """Assign fiscal weeks and sum daily CAD spend within each week."""
    with Path(config_path).open(encoding="utf-8") as config_file:
        fiscal_years = yaml.safe_load(config_file)["fiscal_calendar"]["years"]

    spend_date = F.col("spend_date")
    week_start = F.col("week_start")
    fiscal_periods = []

    # Use the fiscal year boundaries to assign the year and number the week.
    for period in fiscal_years:
        fiscal_start = F.lit(period["start_date"]).cast("date")
        fiscal_end = F.lit(period["end_date"]).cast("date")
        fiscal_week = (F.floor(F.datediff(week_start, fiscal_start) / 7) + 1).cast(
            "int"
        )

        fiscal_periods.append(
            F.when(
                spend_date.between(fiscal_start, fiscal_end),
                F.struct(
                    F.lit(period["fiscal_year"]).alias("fiscal_year"),
                    fiscal_week.alias("fiscal_week"),
                ),
            )
        )

    # Spark's dayofweek returns 1 for Sunday.
    dated = (
        daily.withColumn("week_start", F.date_sub(spend_date, F.dayofweek(spend_date) - 1))
        .withColumn("week_end", F.date_add(week_start, 6))
        .withColumn("_fiscal_period", F.coalesce(*fiscal_periods))
    )

    if dated.filter(F.col("_fiscal_period").isNull()).take(1):
        raise ValueError("Daily spend contains a date outside the fiscal calendar.")

    # Combine the daily campaign lists into one sorted, distinct weekly list.
    weekly_campaigns = F.array_sort(
        F.array_distinct(F.flatten(F.collect_list("campaign_ids")))
    )

    return (
        dated.select("*", "_fiscal_period.*")
        .groupBy("fiscal_year", "fiscal_week", "week_start", "week_end", *SPEND_KEYS)
        .agg(
            F.sum("daily_spend_cad").alias("weekly_spend_cad"),
            F.concat_ws(", ", weekly_campaigns).alias("campaign_id"),
        )
    )


def main() -> None:
    """Run Meta Gold with the parameters supplied by the Databricks job."""
    parser = argparse.ArgumentParser(description="Aggregate Meta spend for Gold.")
    parser.add_argument(
        "--silver-table",
        required=True,
        help="Fully qualified input table containing valid Meta Silver records.",
    )
    parser.add_argument(
        "--gold-table",
        required=True,
        help="Fully qualified target table for weekly Meta spend.",
    )
    parser.add_argument(
        "--audit-table",
        help="Optional fully qualified audit table name.",
    )
    args = parser.parse_args()

    logger = get_logger(PIPELINE, LAYER, TASK)
    spark = SparkSession.builder.appName("Media Gold - Meta").getOrCreate()

    try:
        logger.info("Starting Meta daily and fiscal weekly aggregation")

        silver = spark.table(args.silver_table)
        daily = aggregate_daily_spend(silver)
        weekly = aggregate_weekly_spend(daily)

        # Reconcile spend before replacing the published Gold table.
        silver_total = silver.agg(F.sum("spend_amount")).first()[0]
        daily_total = daily.agg(F.sum("daily_spend_cad")).first()[0]
        weekly_total = weekly.agg(F.sum("weekly_spend_cad")).first()[0]

        if silver_total is None or not (silver_total == daily_total == weekly_total):
            raise ValueError(
                "Meta spend did not reconcile: "
                f"Silver={silver_total}, daily={daily_total}, weekly={weekly_total}"
            )

        weekly.write.format("delta").mode("overwrite").saveAsTable(args.gold_table)

        weekly_count = spark.table(args.gold_table).count()
        message = (
            f"Weekly rows={weekly_count:,}, reconciled spend CAD={weekly_total:,.2f}"
        )
        logger.info("%s", message)

        if args.audit_table:
            write_audit(
                spark, args.audit_table, PIPELINE, LAYER, TASK,
                "SUCCESS", weekly_count, message,
            )

    except Exception as error:
        logger.exception("Meta Gold task failed")

        if args.audit_table:
            # Preserve the original task error if the failure audit also fails.
            try:
                write_audit(
                    spark, args.audit_table, PIPELINE, LAYER, TASK,
                    "FAILED", 0, str(error),
                )
            except Exception:
                logger.exception("Could not write the Meta Gold failure audit")

        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    main()