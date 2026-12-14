"""Clean TV records and write the Silver and quarantine Delta tables.

Purpose
    Prepare TV media spend for downstream processing and retain
    records that require review.

Input
    The raw TV CSV in a Unity Catalog volume, the campaign master
    table, and the province-banner reference table.

Output
    A Silver Delta table with valid TV records and a quarantine Delta
    table with rejected records and their reasons.

Operations
    1. Remove exact copies, clean text, and standardize columns and dates.
    2. Match campaign, province, and banner values against reference tables.
    3. Standardize network names, parse spots and costs, and convert spend to CAD.
    4. Separate invalid rows and resolve repeated source record IDs.
    5. Overwrite both target tables, log their row counts, and audit the run
       when an audit table is configured.
"""

import argparse

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from media.src.silver.common.common_cleaning import (
    clean_common_fields,
    read_media_csv,
)
from media.src.silver.common.column_standardization import (
    standardize_campaign_names,
    standardize_campaigns,
    standardize_columns,
    standardize_province_banner,
    validate_province_banner_pair,
)
from media.src.silver.common.value_standardization import (
    apply_spend_rules,
    convert_spend_to_cad,
    standardize_amounts,
    standardize_values,
)
from media.src.silver.common.duplicate_handling import (
    consolidate_duplicate_record_ids,
    remove_exact_duplicates,
    validate_record_id_uniqueness,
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

TV_COLUMNS = (
    "tv_record_id_PK_SK",
    "campaign_id_NK",
    "campaign_name",
    "broadcast_date",
    "province_name",
    "tv_network",
    "spots_aired",
    "gross_media_cost",
    "net_media_cost",
    "retail_banner",
    "currency_code",
)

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
    """Return valid Silver records and TV records needing review."""
    # Remove exact source copies before cleaning changes the text values.
    cleaned = remove_exact_duplicates(df)
    cleaned = clean_common_fields(cleaned)
    standardized = standardize_columns(cleaned, PLATFORM)

    # Parse dates and check campaign, province, and banner values.
    checked = standardize_values(standardized)
    checked = standardize_campaigns(checked, campaign_master)
    checked = standardize_campaign_names(checked, campaign_master)
    checked = standardize_province_banner(checked, province_banner)
    checked = validate_province_banner_pair(checked, province_banner)

    # Keep the original network and spot values for quarantine.
    network_lookup = F.create_map(
        *(F.lit(value) for pair in NETWORK_ALIASES.items() for value in pair)
    )
    raw_network = F.col("tv_network_raw")
    raw_spots = F.col("spots_aired_raw")

    checked = (
        checked.withColumn("tv_network_raw", F.col("tv_network"))
        .withColumn(
            "tv_network",
            F.coalesce(F.element_at(network_lookup, F.lower(raw_network)), raw_network),
        )
        .withColumn("spots_aired_raw", F.col("spots_aired"))
        .withColumn(
            "spots_aired",
            F.when(
                raw_spots.rlike(r"^[+-]?[0-9]+$"),
                F.expr("try_cast(spots_aired_raw AS BIGINT)"),
            ),
        )
    )

    # Parse costs and apply the currency default while retaining missing costs.
    checked = standardize_amounts(checked, PLATFORM)
    checked = apply_spend_rules(checked, [])

    for field in COST_COLUMNS:
        status_field = f"{field}_status"
        checked = checked.withColumn(
            status_field,
            F.when(F.col(field) < 0, "negative").otherwise(F.col(status_field)),
        )

    # Use nonnegative net cost unless it exceeds a nonnegative gross cost.
    gross_cost = F.col("gross_media_cost")
    net_cost = F.col("net_media_cost")
    net_exceeds_gross = (gross_cost >= 0) & (net_cost > gross_cost)
    valid_net_cost = (net_cost >= 0) & ~F.coalesce(net_exceeds_gross, F.lit(False))

    checked = checked.withColumn("spend_amount", F.when(valid_net_cost, net_cost))
    checked = convert_spend_to_cad(checked)

    # Add TV-specific checks to the shared quarantine rules.
    spots = F.col("spots_aired")
    spots_reason = (
        F.when(raw_spots.isNull(), "spots_aired_missing")
        .when(spots.isNull(), "spots_aired_invalid")
        .when(spots < 0, "spots_aired_negative")
        .when(spots == 0, "spots_aired_zero")
        .when(spots == SPOTS_PLACEHOLDER, "spots_aired_placeholder")
    )
    tv_reasons = (
        F.when(F.col("tv_network").isNull(), "tv_network_missing"),
        spots_reason,
        F.when(F.col("net_media_cost_status") == "missing", "net_media_cost_missing"),
        F.when(net_exceeds_gross, "net_exceeds_gross"),
    )

    silver_columns = [
        *standardized.columns,
        "currency_before_fx",
        "spend_amount",
        "fiscal_year",
    ]
    silver, quarantine = split_quarantine(
        checked,
        silver_columns,
        additional_reasons=tv_reasons,
    )

    # Resolve repeated IDs among valid rows and send conflicts to quarantine.
    silver, duplicate_conflicts = consolidate_duplicate_record_ids(
        silver, [*COST_COLUMNS, "spend_amount"]
    )
    duplicate_conflicts = duplicate_conflicts.withColumn(
        "quarantine_reasons",
        F.array(F.lit("duplicate_record_id_review")),
    )
    quarantine = quarantine.unionByName(
        duplicate_conflicts,
        allowMissingColumns=True,
    )

    validate_record_id_uniqueness(silver)
    return silver, quarantine


def main() -> None:
    """Run TV Silver with the parameters supplied by the Databricks job."""
    parser = argparse.ArgumentParser(description="Run the TV Silver task.")
    parser.add_argument(
        "--source-path",
        required=True,
        help="Path to the original TV CSV in the Unity Catalog volume.",
    )
    parser.add_argument(
        "--campaign-table",
        required=True,
        help="Fully qualified campaign master table name.",
    )
    parser.add_argument(
        "--province-banner-table",
        required=True,
        help="Fully qualified province-banner reference table name.",
    )
    parser.add_argument(
        "--silver-table",
        required=True,
        help="Fully qualified target table for valid TV records.",
    )
    parser.add_argument(
        "--quarantine-table",
        required=True,
        help="Fully qualified target table for TV records needing review.",
    )
    parser.add_argument(
        "--audit-table",
        help="Optional fully qualified audit table name.",
    )
    args = parser.parse_args()

    logger = get_logger(PIPELINE, LAYER, TASK)
    spark = SparkSession.builder.appName("Media Silver - TV").getOrCreate()

    try:
        logger.info("Starting TV Silver cleaning")
        spark.conf.set("spark.sql.legacy.timeParserPolicy", "CORRECTED")

        raw = read_media_csv(spark, args.source_path, TV_COLUMNS, platform=PLATFORM,)
        campaign_master = spark.table(args.campaign_table)
        province_banner = spark.table(args.province_banner_table)

        silver, quarantine = clean_tv(raw, campaign_master, province_banner)

        # Refresh both output tables for this run.
        (
            silver.write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .partitionBy("fiscal_year")
            .saveAsTable(args.silver_table)
        )
        quarantine.write.format("delta").mode("overwrite").saveAsTable(
            args.quarantine_table
        )

        # Count the saved rows for logging and auditing.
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
            # Preserve the original task error if the failure audit also fails.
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