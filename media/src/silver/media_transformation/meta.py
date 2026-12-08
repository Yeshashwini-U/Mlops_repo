"""Clean Meta records and write the Silver and quarantine Delta tables."""

import argparse

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from media.src.bronze.meta_ingestion import read_meta_csv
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
    fill_fx_rates,
    standardize_amounts,
    standardize_values,
)
from media.src.silver.quarantine.quarantine_handler import split_quarantine
from utils.audit import write_audit
from utils.logger import get_logger


PIPELINE = "media"
LAYER = "silver"
TASK = "clean_meta"


def clean_meta(
    df: DataFrame,
    campaign_master: DataFrame,
    province_banner: DataFrame,
    fx_rates: DataFrame,
) -> tuple[DataFrame, DataFrame]:
    """Return clean Silver rows and quarantined Meta rows."""
    amount_columns = ["spend_amount"]

    deduplicated = remove_exact_duplicates(df)
    cleaned = clean_common_fields(deduplicated)
    standardized = standardize_columns(cleaned, "Meta")

    checked = standardize_values(standardized)
    checked = standardize_campaigns(checked, campaign_master)
    checked = standardize_campaign_names(checked, campaign_master)
    checked = standardize_province_banner(checked, province_banner)
    checked = validate_province_banner_pair(checked, province_banner)
    checked = standardize_amounts(checked, "Meta")
    checked = apply_spend_rules(checked, amount_columns)
    checked = convert_spend_to_cad(checked, fx_rates)

    silver, quarantine = split_quarantine(checked, standardized.columns)

    silver, duplicate_conflicts = consolidate_duplicate_record_ids(
        silver, amount_columns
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
    """Run the Meta Silver stage as a Python script task."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source-path", required=True)
    parser.add_argument("--campaign-table", required=True)
    parser.add_argument("--province-banner-table", required=True)
    parser.add_argument("--fx-rates-table", required=True)
    parser.add_argument("--silver-table", required=True)
    parser.add_argument("--quarantine-table", required=True)
    parser.add_argument("--audit-table")
    args = parser.parse_args()

    logger = get_logger(PIPELINE, LAYER, TASK)
    spark = SparkSession.builder.appName("Media Silver - Meta").getOrCreate()

    try:
        logger.info("Starting Meta Silver cleaning")
        spark.conf.set("spark.sql.legacy.timeParserPolicy", "CORRECTED")

        raw = read_meta_csv(spark, args.source_path)
        campaign_master = spark.table(args.campaign_table)
        province_banner = spark.table(args.province_banner_table)
        fx_rates = fill_fx_rates(spark.table(args.fx_rates_table))

        silver, quarantine = clean_meta(
            raw, campaign_master, province_banner, fx_rates
        )

        silver.write.format("delta").mode("overwrite").saveAsTable(
            args.silver_table
        )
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
        logger.exception("Meta Silver task failed")

        if args.audit_table:
            try:
                write_audit(
                    spark, args.audit_table, PIPELINE, LAYER, TASK,
                    "FAILED", 0, str(error),
                )
            except Exception:
                logger.exception("Could not write the Meta Silver failure audit")

        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    main()