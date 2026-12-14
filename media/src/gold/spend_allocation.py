"""Allocate consolidated weekly media spend to stores by province and banner
and publish the final Gold table as CSV to ADLS Gen2."""

import argparse

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

WEEKLY_KEYS = (
    "media_platform", "fiscal_year", "fiscal_week", "week_start",
    "week_end", "province", "banner", "campaign_id",
)
JOIN_KEYS = ("_province_key", "_banner_key")


def allocate_weekly_spend(media: DataFrame, geography: DataFrame) -> DataFrame:
    """Allocate each media row to eligible stores and preserve its exact cents."""
    media = media.select(
        *WEEKLY_KEYS,
        "weekly_spend_cad",
        F.lower(F.trim("province")).alias("_province_key"),
        F.lower(F.trim("banner")).alias("_banner_key"),
        (F.col("weekly_spend_cad") * 100).cast("decimal(18,0)").alias("_cents"),
    )
    stores = geography.select(
        "store_id",
        F.lower(F.trim("province_name")).alias("_province_key"),
        F.lower(F.trim("banner")).alias("_banner_key"),
        (F.col("store_weight").cast("decimal(18,9)") * 1000000000)
        .cast("decimal(18,0)").alias("_weight"),
    )
    if media.isEmpty() or stores.isEmpty():
        raise ValueError("Media and geography inputs must both contain rows")
    if media.filter(
        F.col("_cents").isNull() | (F.col("_cents") < 0)
        | (F.col("weekly_spend_cad") != F.col("_cents") / 100)
    ).take(1):
        raise ValueError("Weekly spend must be nonnegative and expressed in whole cents")
    if stores.filter(
        F.col("store_id").isNull() | (F.trim("store_id") == "")
        | F.col("_weight").isNull() | (F.col("_weight") <= 0)
        | F.col("_province_key").isNull() | (F.col("_province_key") == "")
        | F.col("_banner_key").isNull() | (F.col("_banner_key") == "")
    ).take(1):
        raise ValueError("Every store requires an ID, province, banner and positive weight")
    if stores.groupBy("store_id").count().filter("count > 1").take(1):
        raise ValueError("Geography contains duplicate store IDs")
    if media.groupBy(*WEEKLY_KEYS).count().filter("count > 1").take(1):
        raise ValueError("Media contains duplicate weekly keys")

    # Fail before allocation when a province and banner pair has no store.
    unmatched = (
        media.join(stores.select(*JOIN_KEYS).distinct(), list(JOIN_KEYS), "left_anti")
        .groupBy("province", "banner")
        .agg(F.count("*").alias("weekly_rows"), F.sum("weekly_spend_cad").alias("spend_cad"))
        .orderBy(F.desc("spend_cad"), "province", "banner")
        .take(10)
    )
    if unmatched:
        raise ValueError(f"Weekly spend has no eligible stores. First 10 pairs: {unmatched}")

    group = Window.partitionBy(*JOIN_KEYS)
    weekly_row = Window.partitionBy(*WEEKLY_KEYS)
    remainder_order = weekly_row.orderBy(F.desc("_remainder"), "store_id")
    stores = stores.withColumn("_weight_total", F.sum("_weight").over(group))
    allocation = (
        media.join(stores, list(JOIN_KEYS), "inner")
        .withColumn("_numerator", F.col("_cents") * F.col("_weight"))
        .withColumn("_base_cents", F.expr("_numerator DIV _weight_total"))
        .withColumn("_remainder", F.expr("_numerator % _weight_total"))
        .withColumn("_unassigned", F.col("_cents") - F.sum("_base_cents").over(weekly_row))
        .withColumn("_rank", F.row_number().over(remainder_order))
    )
    # Give leftover cents to the largest remainders, using store ID to break ties.
    store_cents = F.col("_base_cents") + F.when(F.col("_rank") <= F.col("_unassigned"), 1).otherwise(0)
    return allocation.select(
        *WEEKLY_KEYS,
        "store_id",
        "weekly_spend_cad",
        (store_cents / F.lit("100").cast("decimal(3,0)"))
        .cast("decimal(20,2)").alias("allocated_spend_cad"),
    )


def main() -> None:
    """Run the allocation as a standalone Databricks Python task."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--media-table", required=True)
    parser.add_argument("--geography-path", required=True)
    parser.add_argument("--output-table", required=True)
    parser.add_argument("--gold-adls-path", required=True)

    args = parser.parse_args()
    if args.output_table.lower() == args.media_table.lower():
        parser.error("Choose a separate output table")

    spark = SparkSession.builder.appName("Allocate weekly media spend").getOrCreate()
    try:
        allocation = allocate_weekly_spend(
            spark.table(args.media_table),
            spark.read.option("header", "true").csv(args.geography_path)
        ).cache()
        try:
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
                raise ValueError(f"Store allocations did not reconcile: {mismatches[0]}")

            allocation.drop("weekly_spend_cad").write.format("delta").mode("overwrite").saveAsTable(
                args.output_table
            )
            print(f"Saved reconciled store allocations to {args.output_table}")

            # Publish the final Gold Delta table as CSV to external ADLS.
            (
                spark.table(args.output_table)
                .write.format("csv")
                .mode("overwrite")
                .option("header", "true")
                .save(args.gold_adls_path)
            )
            print(f"Published Gold CSV to {args.gold_adls_path}")

        finally:
            allocation.unpersist()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()