"""Clean Flyers records and write the Silver and quarantine Delta tables.

Purpose
    Prepare Flyers media spend for downstream processing and retain
    records that require review.

Input
    The raw Flyers CSV in a Unity Catalog volume, the campaign master
    table, and the province-banner reference table.

Output
    A Silver Delta table with valid Flyers records and a quarantine
    Delta table with rejected records and their reasons.

Operations
    1. Remove exact copies, clean text, and standardize columns and dates.
    2. Match campaign, province, and banner values against reference tables.
    3. Standardize distribution types, parse copy counts and costs, and
       convert eligible spend to CAD.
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
TASK = "clean_flyers"
PLATFORM = "Flyers"

FLYERS_COLUMNS = (
    "flyer_record_id_PK_SK",
    "campaign_id_NK",
    "flyer_campaign_name",
    "distribution_date",
    "province_name",
    "retail_banner",
    "distribution_type",
    "copies_distributed",
    "distribution_cost",
    "printing_cost",
    "currency_code",
)

COST_COLUMNS = ["distribution_cost", "printing_cost"]
COPY_PLACEHOLDERS = (999999, 9999999)

DISTRIBUTION_TYPES = {
    "door-to-door": "Door-to-Door",
    "door to door": "Door-to-Door",
    "dtd": "Door-to-Door",
    "newspaper insert": "Newspaper Insert",
    "in-store handout": "In-Store Handout",
    "instore handout": "In-Store Handout",
    "direct mail": "Direct Mail",
    "direct-mail": "Direct Mail",
    "community distribution": "Community Distribution",
}


def clean_flyers(
    df: DataFrame,
    campaign_master: DataFrame,
    province_banner: DataFrame,
) -> tuple[DataFrame, DataFrame]:
    """Return valid Silver records and Flyers records needing review."""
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

    # Keep the original distribution type and copy count for quarantine.
    distribution_lookup = F.create_map(
        *(F.lit(value) for pair in DISTRIBUTION_TYPES.items() for value in pair)
    )
    raw_distribution_type = F.col("distribution_type_raw")
    raw_copies = F.col("copies_distributed_raw")

    checked = (
        checked.withColumn("distribution_type_raw", F.col("distribution_type"))
        .withColumn(
            "distribution_type",
            F.element_at(distribution_lookup, F.lower(raw_distribution_type)),
        )
        .withColumn("copies_distributed_raw", F.col("copies_distributed"))
        .withColumn(
            "copies_distributed",
            F.when(
                raw_copies.rlike(r"^[+-]?[0-9]+$"),
                F.expr("try_cast(copies_distributed_raw AS BIGINT)"),
            ),
        )
    )

    checked = standardize_amounts(checked, PLATFORM)
    checked = apply_spend_rules(checked, COST_COLUMNS)

    # The status columns distinguish missing costs from explicit zero costs.
    distribution_status = F.col("distribution_cost_status")
    printing_status = F.col("printing_cost_status")
    both_costs_missing = (distribution_status == "missing") & (
        printing_status == "missing"
    )
    costs_valid = (
        distribution_status.isin("valid", "missing")
        & printing_status.isin("valid", "missing")
        & ~both_costs_missing
    )

    checked = checked.withColumn(
        "spend_amount",
        F.when(
            costs_valid,
            F.expr("try_cast(distribution_cost + printing_cost AS DECIMAL(18, 2))"),
        ),
    )
    total_invalid = F.when(
        costs_valid & F.col("spend_amount").isNull(),
        "flyer_spend_total_invalid",
    )
    checked = convert_spend_to_cad(checked)

    # Add Flyers-specific checks to the shared quarantine rules.
    copies = F.col("copies_distributed")
    distribution_reason = (
        F.when(raw_distribution_type.isNull(), "distribution_type_missing")
        .when(F.col("distribution_type").isNull(), "distribution_type_invalid")
    )
    copies_reason = (
        F.when(raw_copies.isNull(), "copies_distributed_missing")
        .when(copies.isNull(), "copies_distributed_invalid")
        .when(copies < 0, "copies_distributed_negative")
        .when(copies == 0, "copies_distributed_zero")
        .when(copies.isin(*COPY_PLACEHOLDERS), "copies_distributed_placeholder")
    )
    flyers_reasons = (
        distribution_reason,
        copies_reason,
        F.when(both_costs_missing, "both_flyer_costs_missing"),
        total_invalid,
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
        additional_reasons=flyers_reasons,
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
    """Run Flyers Silver with the parameters supplied by the Databricks job."""
    parser = argparse.ArgumentParser(description="Run the Flyers Silver task.")
    parser.add_argument(
        "--source-path",
        required=True,
        help="Path to the original Flyers CSV in the Unity Catalog volume.",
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
        help="Fully qualified target table for valid Flyers records.",
    )
    parser.add_argument(
        "--quarantine-table",
        required=True,
        help="Fully qualified target table for Flyers records needing review.",
    )
    parser.add_argument(
        "--audit-table",
        help="Optional fully qualified audit table name.",
    )
    args = parser.parse_args()

    logger = get_logger(PIPELINE, LAYER, TASK)
    spark = SparkSession.builder.appName("Media Silver - Flyers").getOrCreate()

    try:
        logger.info("Starting Flyers Silver cleaning")
        spark.conf.set("spark.sql.legacy.timeParserPolicy", "CORRECTED")

        raw = read_media_csv(spark, args.source_path, FLYERS_COLUMNS, platform=PLATFORM)
        campaign_master = spark.table(args.campaign_table)
        province_banner = spark.table(args.province_banner_table)

        silver, quarantine = clean_flyers(raw, campaign_master, province_banner)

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
        logger.exception("Flyers Silver task failed")

        if args.audit_table:
            # Preserve the original task error if the failure audit also fails.
            try:
                write_audit(
                    spark, args.audit_table, PIPELINE, LAYER, TASK,
                    "FAILED", 0, str(error),
                )
            except Exception:
                logger.exception("Could not write the Flyers Silver failure audit")

        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    main()