"""Collect rejection reasons and split Media Silver records.

Purpose
    Identify rows that need review and keep valid rows for Silver.

Input
    A PySpark DataFrame with validation status columns, the desired Silver
    columns in output order, and optional platform-specific reason expressions.

Output
    Two PySpark DataFrames. Silver contains the requested columns. Quarantine
    retains the input columns and includes a quarantine_reasons array.

Operations
    1. Collect the shared campaign, date, geography, currency, and amount reasons.
    2. Add any platform-specific reasons and remove null entries.
    3. Send rows with reasons to quarantine and the remaining rows to Silver.
"""

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F


def split_quarantine(
    df: DataFrame,
    silver_columns: list[str],
    *,
    additional_reasons: tuple[Column, ...] = (),
) -> tuple[DataFrame, DataFrame]:
    """Return accepted Silver rows and quarantined rows with their reasons."""
    shared_reasons = _collect_reasons(df, silver_columns)
    reasons = F.array_compact(F.array(*shared_reasons, *additional_reasons))

    checked = df.withColumn("quarantine_reasons", reasons)
    has_reasons = F.size("quarantine_reasons") > 0

    silver = checked.filter(~has_reasons).select(*silver_columns)
    quarantine = checked.filter(has_reasons)

    return silver, quarantine


def _collect_reasons(df: DataFrame, silver_columns: list[str]) -> list[Column]:
    """Build the shared rejection reason expressions in output order."""
    date_status = F.col("date_status")
    province_ok = F.col("province_ok")
    banner_ok = F.col("banner_ok")
    pair_ok = F.col("province_banner_pair_ok")

    reasons = [
        F.when(F.col("campaign_id_status") == "unmatched", "campaign_id_unmatched"),
        F.when(date_status != "valid", F.concat(F.lit("date_"), date_status)),
        F.when(~province_ok, "province_unrecognized"),
        F.when(~banner_ok, "banner_unrecognized"),
        F.when(province_ok & banner_ok & ~pair_ok, "province_banner_pair_invalid"),
        F.col("fx_quarantine_reason"),
    ]

    # Only decimal Silver fields with a status column get amount reasons.
    input_columns = set(df.columns)
    for field in silver_columns:
        status_name = f"{field}_status"
        if status_name in input_columns and df.schema[field].dataType.typeName() == "decimal":
            status = F.col(status_name)
            reasons.append(
                F.when(
                    status.isin("invalid", "negative"),
                    F.concat(F.lit(f"{field}_"), status),
                )
            )

    return reasons