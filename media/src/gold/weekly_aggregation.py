"""Aggregate validated media spend by day and fiscal week."""

import argparse
from pathlib import Path

import yaml
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from utils.audit import write_audit
from utils.logger import get_logger

from media.src.silver.common.column_standardization import MEDIA_CONFIG

SPEND_KEYS = ("banner", "province")

PIPELINE = "media"
LAYER = "gold"
TASK = "aggregate_meta_spend"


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
    """Sum daily CAD spend into Sunday–Saturday fiscal weeks."""
    with Path(config_path).open(encoding="utf-8") as config_file:
        fiscal_years = yaml.safe_load(config_file)["fiscal_calendar"]["years"]

    spend_date = F.col("spend_date")
    week_start = F.date_sub(spend_date, F.dayofweek(spend_date) - 1)

    fiscal_periods = []
    for period in fiscal_years:
        start = F.lit(period["start_date"]).cast("date")
        end = F.lit(period["end_date"]).cast("date")
        fiscal_periods.append(
            F.when(
                spend_date.between(start, end),
                F.struct(
                    F.lit(period["fiscal_year"]).alias("fiscal_year"),
                    (F.floor(F.datediff(week_start, start) / 7) + 1)
                    .cast("int")
                    .alias("fiscal_week"),
                ),
            )
        )

    dated = (
        daily.withColumn("week_start", week_start)
        .withColumn("week_end", F.date_add("week_start", 6))
        .withColumn("_fiscal_period", F.coalesce(*fiscal_periods))
    )

    if dated.filter(F.col("_fiscal_period").isNull()).take(1):
        raise ValueError("Daily spend contains a date outside the fiscal calendar.")

    return (
        dated.select("*", "_fiscal_period.*")
        .groupBy("fiscal_year", "fiscal_week", "week_start", "week_end", *SPEND_KEYS)
        .agg(
            F.sum("daily_spend_cad").alias("weekly_spend_cad"),
            F.concat_ws(
                ", ",
                F.array_sort(
                    F.array_distinct(F.flatten(F.collect_list("campaign_ids")))
                ),
            ).alias("campaign_id"),
        )
    )


def main() -> None:
    """Run the Meta Gold stage as a Python script task."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--silver-table", required=True)
    parser.add_argument("--gold-table", required=True)
    parser.add_argument("--audit-table")
    args = parser.parse_args()

    logger = get_logger(PIPELINE, LAYER, TASK)
    spark = SparkSession.builder.appName("Media Gold - Meta").getOrCreate()

    try:
        logger.info("Starting Meta daily and fiscal weekly aggregation")

        silver = spark.table(args.silver_table)
        daily = aggregate_daily_spend(silver)
        weekly = aggregate_weekly_spend(daily)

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
