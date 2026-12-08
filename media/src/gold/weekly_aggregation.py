"""Aggregate validated media spend by day and fiscal week."""

from pathlib import Path

import yaml
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


MEDIA_CONFIG = Path(__file__).resolve().parents[3] / "config" / "media.yml"
SPEND_KEYS = ("campaign_id", "banner", "province")


def aggregate_daily_spend(silver: DataFrame) -> DataFrame:
    """Sum CAD spend by date, campaign, banner, and province."""
    return silver.groupBy("spend_date", *SPEND_KEYS).agg(
        F.sum("spend_amount").alias("daily_spend_cad")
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
        .agg(F.sum("daily_spend_cad").alias("weekly_spend_cad"))
    )
    