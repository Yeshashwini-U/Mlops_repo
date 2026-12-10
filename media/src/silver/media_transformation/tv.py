"""Clean TV records and write Silver and quarantine Delta tables."""

import argparse

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from media.src.bronze.tv_ingestion import read_tv_csv
from media.src.silver.common.column_standardization import (
    standardize_campaign_names,
    standardize_campaigns,
    standardize_columns,
    standardize_province_banner,
    validate_province_banner_pair,
)
from media.src.silver.common.common_cleaning import clean_common_fields
from media.src.silver.common.duplicate_handling import (
    consolidate_duplicate_record_ids,
    remove_exact_duplicates,
    validate_record_id_uniqueness,
)
from media.src.silver.common.value_standardization import (
    apply_spend_rules,
    convert_spend_to_cad,
    standardize_amounts,
    standardize_values,
)
from media.src.silver.quarantine.quarantine_handler import split_quarantine
from utils.audit import write_audit
from utils.logger import get_logger


PIPELINE = "media"
LAYER = "silver"
TASK = "clean_tv"
PLATFORM = "TV"
SPOTS_PLACEHOLDER = 99
COST_COLUMNS = ("gross_media_cost", "net_media_cost")

NETWORK_ALIASES = {
    "c.b.c.": "CBC",
    "global tv": "Global",
    "food network": "Food Network Canada",
    "city tv": "Citytv",
    "ctv news": "CTV News Channel",
}


def clean_tv(
    df: DataFrame,
    campaign_master: DataFrame,
    province_banner: DataFrame,
) -> tuple[DataFrame, DataFrame]:
    """Return clean TV rows and quarantined rows with their reasons."""
    cleaned = clean_common_fields(remove_exact_duplicates(df))
    standardized = standardize_columns(cleaned, PLATFORM)

    checked = standardize_values(standardized)
    checked = standardize_campaigns(checked, campaign_master)
    checked = standardize_campaign_names(checked, campaign_master)
    checked = standardize_province_banner(checked, province_banner)
    checked = validate_province_banner_pair(checked, province_banner)

    network_aliases = F.create_map(
        *(F.lit(value) for pair in NETWORK_ALIASES.items() for value in pair)
    )
    checked = (
        checked.withColumn("tv_network_raw", F.col("tv_network"))
        .withColumn(
            "tv_network",
            F.coalesce(
                F.element_at(network_aliases, F.lower("tv_network_raw")),
                F.col("tv_network_raw"),
            ),
        )
        .withColumn("spots_aired_raw", F.col("spots_aired"))
        .withColumn(
            "spots_aired",
            F.when(
                F.col("spots_aired_raw").rlike(r"^[+-]?[0-9]+$"),
                F.expr("try_cast(spots_aired_raw AS BIGINT)"),
            ),
        )
    )

    checked = standardize_amounts(checked, PLATFORM)

    # Apply the shared currency default and preserve missing TV costs.
    checked = apply_spend_rules(checked, [])
    for field in COST_COLUMNS:
        status = f"{field}_status"
        checked = checked.withColumn(
            status,
            F.when(F.col(field) < 0, F.lit("negative")).otherwise(F.col(status)),
        )

    gross = F.col("gross_media_cost")
    net = F.col("net_media_cost")
    net_exceeds_gross = (gross >= 0) & (net > gross)

    checked = checked.withColumn(
        "spend_amount",
        F.when((net >= 0) & ~F.coalesce(net_exceeds_gross, F.lit(False)), net),
    )
    checked = convert_spend_to_cad(checked)

    spots = F.col("spots_aired")
    spots_reason = (
        F.when(F.col("spots_aired_raw").isNull(), F.lit("spots_aired_missing"))
        .when(spots.isNull(), F.lit("spots_aired_invalid"))
        .when(spots < 0, F.lit("spots_aired_negative"))
        .when(spots == 0, F.lit("spots_aired_zero"))
        .when(spots == SPOTS_PLACEHOLDER, F.lit("spots_aired_placeholder"))
    )

    silver_columns = [*standardized.columns, "currency_before_fx", "spend_amount"]
    silver, quarantine = split_quarantine(
        checked,
        silver_columns,
        additional_reasons=(
            F.when(F.col("tv_network").isNull(), F.lit("tv_network_missing")),
            spots_reason,
            F.when(
                F.col("net_media_cost_status") == "missing",
                F.lit("net_media_cost_missing"),
            ),
            F.when(net_exceeds_gross, F.lit("net_exceeds_gross")),
        ),
    )

    silver, duplicate_conflicts = consolidate_duplicate_record_ids(
        silver, [*COST_COLUMNS, "spend_amount"]
    )
    duplicate_conflicts = duplicate_conflicts.withColumn(
        "quarantine_reasons",
        F.array(F.lit("duplicate_record_id_review")),
    )
    quarantine = quarantine.unionByName(
        duplicate_conflicts, allowMissingColumns=True
    )

    validate_record_id_uniqueness(silver)
    return silver, quarantine


def main() -> None:
    """Run TV Silver as a Python script task."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source-path", required=True)
    parser.add_argument("--campaign-table", required=True)
    parser.add_argument("--province-banner-table", required=True)
    parser.add_argument("--silver-table", required=True)
    parser.add_argument("--quarantine-table", required=True)
    parser.add_argument("--audit-table")
    args = parser.parse_args()

    logger = get_logger(PIPELINE, LAYER, TASK)
    spark = SparkSession.builder.appName("Media Silver - TV").getOrCreate()

    try:
        logger.info("Starting TV Silver cleaning")
        spark.conf.set("spark.sql.legacy.timeParserPolicy", "CORRECTED")

        raw = read_tv_csv(spark, args.source_path)
        campaign_master = spark.table(args.campaign_table)
        province_banner = spark.table(args.province_banner_table)
        silver, quarantine = clean_tv(raw, campaign_master, province_banner)

        silver.write.format("delta").mode("overwrite").saveAsTable(args.silver_table)
        quarantine.write.format("delta").mode("overwrite").saveAsTable(
            args.quarantine_table
        )

        silver_count = spark.table(args.silver_table).count()
        quarantine_count = spark.table(args.quarantine_table).count()
        message = f"Silver rows={silver_count:,}, quarantine rows={quarantine_count:,}"
        logger.info("%s", message)

        if args.audit_table:
            write_audit(
                spark, args.audit_table, PIPELINE, LAYER, TASK,
                "SUCCESS", silver_count, message,
            )

    except Exception as error:
        logger.exception("TV Silver task failed")
        if args.audit_table:
            try:
                write_audit(
                    spark, args.audit_table, PIPELINE, LAYER, TASK,
                    "FAILED", 0, str(error),
                )
            except Exception:
                logger.exception("Could not write the TV Silver failure audit")
        raise

    finally:
        spark.stop()


if __name__ == "__main__":
    main()