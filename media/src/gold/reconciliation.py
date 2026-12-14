"""Reconcile consolidated weekly media spend with store-level allocations.

Run after spend allocation. Compare exact CAD totals per weekly media key
and fail the task if either side has missing keys, invalid rows or differences.
"""

import argparse
from functools import reduce
from operator import or_

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from media.src.gold.spend_allocation import WEEKLY_KEYS


def _validate_rows(data: DataFrame, amount_column: str, label: str) -> None:
    """Require complete keys and nonnegative amounts expressed in cents."""
    if data.isEmpty():
        raise ValueError(f"{label} input is empty")

    amount = F.col(amount_column)
    cents_amount = F.expr(f"try_cast({amount_column} AS DECIMAL(28, 2))")
    missing_key = reduce(or_, (F.col(key).isNull() for key in WEEKLY_KEYS))
    invalid = (
        missing_key
        | amount.isNull()
        | cents_amount.isNull()
        | (amount < 0)
        | (amount != cents_amount)
    )
    if data.filter(invalid).take(1):
        raise ValueError(f"{label} includes a null weekly key or an invalid CAD amount")


def reconcile_weekly_spend(media: DataFrame, allocation: DataFrame) -> DataFrame:
    """Return one reconciliation result per weekly key from either input."""
    _validate_rows(media, "weekly_spend_cad", "Consolidated media")
    _validate_rows(allocation, "allocated_spend_cad", "Store allocation")

    source = media.groupBy(*WEEKLY_KEYS).agg(
        F.count("*").alias("source_rows"),
        F.sum(F.col("weekly_spend_cad").cast("decimal(28,2)")).alias("source_cad"),
    )
    target = allocation.groupBy(*WEEKLY_KEYS).agg(
        F.count("*").alias("allocation_rows"),
        F.countDistinct(
            F.when(F.trim(F.col("store_id").cast("string")) != "", F.col("store_id"))
        ).alias("distinct_stores"),
        F.sum(F.col("allocated_spend_cad").cast("decimal(28,2)")).alias("allocated_cad"),
    )

    # Keep weekly keys from either side so missing allocations are visible.
    joined = source.join(target, list(WEEKLY_KEYS), "full_outer")
    return joined.withColumn(
        "difference_cad",
        F.col("source_cad").cast("decimal(37,2)") - F.col("allocated_cad").cast("decimal(37,2)"),
    ).withColumn(
        "status",
        F.when(F.col("source_rows").isNull(), "unexpected_allocation")
        .when(F.col("allocation_rows").isNull(), "missing_allocation")
        .when(F.col("source_rows") != 1, "duplicate_source_key")
        .when(F.col("allocation_rows") != F.col("distinct_stores"), "invalid_or_duplicate_store")
        .when(F.col("difference_cad").isNull(), "invalid_total")
        .when(F.col("difference_cad") != 0, "spend_mismatch")
        .otherwise("reconciled"),
    )


def main() -> None:
    """Run reconciliation as a read-only Databricks Python task."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--media-table", required=True)
    parser.add_argument("--allocation-table", required=True)
    args = parser.parse_args()

    spark = SparkSession.builder.appName("Reconcile weekly store spend").getOrCreate()
    try:
        results = reconcile_weekly_spend(
            spark.table(args.media_table), spark.table(args.allocation_table)
        ).cache()
        try:
            results.agg(
                F.count("*").alias("weekly_groups"),
                F.count(F.when(F.col("status") != "reconciled", 1)).alias("failed_groups"),
                F.sum("source_cad").alias("total_source_cad"),
                F.sum("allocated_cad").alias("total_allocated_cad"),
            ).show(truncate=False)
            failures = results.filter(F.col("status") != "reconciled")
            if not failures.isEmpty():
                failures.groupBy("status").count().show(truncate=False)
                failures.orderBy(*WEEKLY_KEYS).show(20, truncate=False)
                raise ValueError("Weekly media spend reconciliation failed. See task output.")
            print("PASS: Every weekly media group reconciles to the cent.")
        finally:
            results.unpersist()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
