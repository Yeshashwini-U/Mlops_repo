"""Collect rejection reasons and split media records for Silver."""

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F


def split_quarantine(
    df: DataFrame,
    silver_columns: list[str],
    *,
    additional_reasons: tuple[Column, ...] = (),
) -> tuple[DataFrame, DataFrame]:
    """Return accepted Silver rows and rejected rows with their reasons."""
    reasons = _collect_reasons(df, silver_columns)
    if additional_reasons:
        reasons = F.concat(
            reasons,
            F.array_compact(F.array(*additional_reasons)),
        )

    checked = df.withColumn("quarantine_reasons", reasons)
    has_reasons = F.size("quarantine_reasons") > 0

    silver = checked.filter(~has_reasons).select(*silver_columns)
    quarantine = checked.filter(has_reasons)
    return silver, quarantine


def _collect_reasons(df: DataFrame, silver_columns: list[str]) -> Column:
    """Collect every applicable rejection reason for each row."""
    campaign_reason = F.when(
        F.col("campaign_id_status") == "unmatched",
        F.lit("campaign_id_unmatched"),
    )
    date_reason = F.when(
        F.col("date_status") != "valid",
        F.concat(F.lit("date_"), F.col("date_status")),
    )

    province_reason = F.when(
        ~F.col("province_ok"),
        F.lit("province_unrecognized"),
    )
    banner_reason = F.when(
        ~F.col("banner_ok"),
        F.lit("banner_unrecognized"),
    )
    pair_reason = F.when(
        F.col("province_ok")
        & F.col("banner_ok")
        & ~F.col("province_banner_pair_ok"),
        F.lit("province_banner_pair_invalid"),
    )

    amount_reasons = [
        F.when(
            F.col(f"{field}_status").isin("invalid", "negative"),
            F.concat(F.lit(f"{field}_"), F.col(f"{field}_status")),
        )
        for field in silver_columns
        if f"{field}_status" in df.columns
        and df.schema[field].dataType.typeName() == "decimal"
    ]

    return F.array_compact(
        F.array(
            campaign_reason,
            date_reason,
            province_reason,
            banner_reason,
            pair_reason,
            F.col("fx_quarantine_reason"),
            *amount_reasons,
        )
    )