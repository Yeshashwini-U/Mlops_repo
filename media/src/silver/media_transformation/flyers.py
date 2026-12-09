"""Clean Flyers records and write Silver and quarantine Delta tables."""

import argparse

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from media.src.bronze.flyers_ingestion import read_flyers_csv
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
TASK = "clean_flyers"
PLATFORM = "Flyers"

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
    """Return clean Silver rows and quarantined Flyers rows."""
    deduplicated = remove_exact_duplicates(df)
    cleaned = clean_common_fields(deduplicated)
    standardized = standardize_columns(cleaned, PLATFORM)

    checked = standardize_values(standardized)
    checked = standardize_campaigns(checked, campaign_master)
    checked = standardize_campaign_names(checked, campaign_master)
    checked = standardize_province_banner(checked, province_banner)
    checked = validate_province_banner_pair(checked, province_banner)

    distribution_lookup = F.create_map(
        *(F.lit(value) for pair in DISTRIBUTION_TYPES.items() for value in pair)
    )
    checked = (
        checked.withColumn("distribution_type_raw", F.col("distribution_type"))
        .withColumn(
            "distribution_type",
            F.element_at(distribution_lookup, F.lower("distribution_type_raw")),
        )
        .withColumn("copies_distributed_raw", F.col("copies_distributed"))
        .withColumn(
            "copies_distributed",
            F.when(
                F.col("copies_distributed_raw").rlike(r"^[+-]?[0-9]+$"),
                F.expr("try_cast(copies_distributed_raw AS BIGINT)"),
            ),
        )
    )

    checked = standardize_amounts(checked, PLATFORM)
    checked = apply_spend_rules(checked, COST_COLUMNS)

    # The original statuses still distinguish blanks from explicit zero costs.
    both_costs_missing = (
        (F.col("distribution_cost_status") == "missing")
        & (F.col("printing_cost_status") == "missing")
    )
    costs_valid = (
        F.col("distribution_cost_status").isin("valid", "missing")
        & F.col("printing_cost_status").isin("valid", "missing")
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
        F.lit("flyer_spend_total_invalid"),
    )
    checked = convert_spend_to_cad(checked)

    copies = F.col("copies_distributed")
    distribution_reason = (
        F.when(
            F.col("distribution_type_raw").isNull(),
            F.lit("distribution_type_missing"),
        )
        .when(F.col("distribution_type").isNull(), F.lit("distribution_type_invalid"))
    )
    copies_reason = (
        F.when(
            F.col("copies_distributed_raw").isNull(),
            F.lit("copies_distributed_missing"),
        )
        .when(copies.isNull(), F.lit("copies_distributed_invalid"))
        .when(copies < 0, F.lit("copies_distributed_negative"))
        .when(copies == 0, F.lit("copies_distributed_zero"))
        .when(
            copies.isin(*COPY_PLACEHOLDERS),
            F.lit("copies_distributed_placeholder"),
        )
    )

    silver_columns = [*standardized.columns, "currency_before_fx", "spend_amount"]
    silver, quarantine = split_quarantine(
        checked,
        silver_columns,
        additional_reasons=(
            distribution_reason,
            copies_reason,
            F.when(both_costs_missing, F.lit("both_flyer_costs_missing")),
            total_invalid,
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
    """Run Flyers Silver as a Python script task."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source-path", required=True)
    parser.add_argument("--campaign-table", required=True)
    parser.add_argument("--province-banner-table", required=True)
    parser.add_argument("--silver-table", required=True)
    parser.add_argument("--quarantine-table", required=True)
    parser.add_argument("--audit-table")
    args = parser.parse_args()

    logger = get_logger(PIPELINE, LAYER, TASK)
    spark = SparkSession.builder.appName("Media Silver - Flyers").getOrCreate()

    try:
        logger.info("Starting Flyers Silver cleaning")
        spark.conf.set("spark.sql.legacy.timeParserPolicy", "CORRECTED")

        raw = read_flyers_csv(spark, args.source_path)
        campaign_master = spark.table(args.campaign_table)
        province_banner = spark.table(args.province_banner_table)
        silver, quarantine = clean_flyers(raw, campaign_master, province_banner)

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
        logger.exception("Flyers Silver task failed")
        if args.audit_table:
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