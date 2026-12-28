"""
PURPOSE:
    Identify invalid media records and separate accepted Silver records
    from records requiring quarantine.

OPERATIONS:
    1. Collect existing campaign, date, geography, currency and amount reasons.
    2. Check whether valid spend dates belong to the expected monthly batch.
    3. Include platform-specific rejection reasons.
    4. Return accepted Silver records and quarantined records.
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

    shared_reasons = _collect_reasons(
        df,
        silver_columns,
    )

    reasons = F.array_compact(
        F.array(
            *shared_reasons,
            *additional_reasons,
        )
    )

    checked = df.withColumn(
        "quarantine_reasons",
        reasons,
    )

    has_reasons = F.size("quarantine_reasons") > 0

    silver = checked.filter(
        ~has_reasons
    ).select(
        *silver_columns
    )

    quarantine = checked.filter(
        has_reasons
    )

    return silver, quarantine


def _collect_reasons(
    df: DataFrame,
    silver_columns: list[str],
) -> list[Column]:
    """Build the shared rejection reason expressions."""

    date_status = F.col("date_status")

    province_ok = F.col("province_ok")

    banner_ok = F.col("banner_ok")

    pair_ok = F.col("province_banner_pair_ok")

    reasons = [

        F.when(
            F.col("campaign_id_status") == "unmatched",
            "campaign_id_unmatched",
        ),

        F.when(
            date_status != "valid",
            F.concat(F.lit("date_"), date_status),
        ),

        F.when(
            ~province_ok,
            "province_unrecognized",
        ),

        F.when(
            ~banner_ok,
            "banner_unrecognized",
        ),

        F.when(
            province_ok & banner_ok & ~pair_ok,
            "province_banner_pair_invalid",
        ),

        F.col("fx_quarantine_reason"),
    ]

    # Quarantine otherwise valid records belonging to another batch month.
    # Invalid dates are already handled by the existing date-status rule.
    if "source_batch_key" in df.columns:

        reasons.append(
            F.when(
                (date_status == "valid")
                & (
                    F.date_format("spend_date", "yyyy_MM")
                    != F.col("source_batch_key")
                ),
                "date_outside_batch_month",
            )
        )

    # Only decimal Silver fields with a status column get amount reasons.
    input_columns = set(df.columns)

    for field in silver_columns:

        status_name = f"{field}_status"

        if (
            status_name in input_columns
            and df.schema[field].dataType.typeName() == "decimal"
        ):

            status = F.col(status_name)

            reasons.append(
                F.when(
                    status.isin("invalid", "negative"),
                    F.concat(
                        F.lit(f"{field}_"),
                        status,
                    ),
                )
            )

    return reasons