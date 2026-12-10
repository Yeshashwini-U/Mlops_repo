"""Clean Radio records and write Silver and quarantine Delta tables."""

import argparse

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from media.src.bronze.radio_ingestion import read_radio_csv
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
TASK = "clean_radio"
PLATFORM = "Radio"
SPOTS_PLACEHOLDER = 99


def _parse_positive_integer(df: DataFrame, field: str) -> DataFrame:
    """Parse a whole-number field and keep its source text for quarantine."""
    raw_field = f"{field}_raw"
    return df.withColumnRenamed(field, raw_field).withColumn(
        field,
        F.when(
            F.col(raw_field).rlike(r"^[+-]?[0-9]+$"),
            F.expr(f"try_cast(`{raw_field}` AS BIGINT)"),
        ),
    )


def _positive_integer_reason(field: str) -> Column:
    """Return the rejection reason for an unusable count or duration."""
    value = F.col(field)
    return (
        F.when(F.col(f"{field}_raw").isNull(), F.lit(f"{field}_missing"))
        .when(value.isNull(), F.lit(f"{field}_invalid"))
        .when(value < 0, F.lit(f"{field}_negative"))
        .when(value == 0, F.lit(f"{field}_zero"))
    )


def clean_radio(
    df: DataFrame,
    campaign_master: DataFrame,
    province_banner: DataFrame,
) -> tuple[DataFrame, DataFrame]:
    """Return clean Radio rows and quarantined rows with their reasons."""
    cleaned = clean_common_fields(remove_exact_duplicates(df))
    standardized = standardize_columns(cleaned, PLATFORM)

    checked = standardize_values(standardized)
    checked = standardize_campaigns(checked, campaign_master)
    checked = standardize_campaign_names(checked, campaign_master)
    checked = standardize_province_banner(checked, province_banner)
    checked = validate_province_banner_pair(checked, province_banner)

    checked = _parse_positive_integer(checked, "ad_duration_seconds")
    checked = _parse_positive_integer(checked, "spots_aired")
    checked = standardize_amounts(checked, PLATFORM)

    # Apply the shared currency default while preserving missing Radio costs.
    checked = apply_spend_rules(checked, [])
    for field in ("gross_media_cost", "net_media_cost"):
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

    silver_columns = [*standardized.columns, "currency_before_fx", "spend_amount"]
    silver, quarantine = split_quarantine(
        checked,
        silver_columns,
        additional_reasons=(
            F.when(F.col("radio_station").isNull(), F.lit("radio_station_missing")),
            _positive_integer_reason("ad_duration_seconds"),
            _positive_integer_reason("spots_aired"),
            F.when(
                F.col("spots_aired") == SPOTS_PLACEHOLDER,
                F.lit("spots_aired_placeholder"),
            ),
            F.when(
                F.col("net_media_cost_status") == "missing",
                F.lit("net_media_cost_missing"),
            ),
            F.when(net_exceeds_gross, F.lit("net_exceeds_gross")),
        ),
    )

    silver, duplicate_conflicts = consolidate_duplicate_record_ids(
        silver, ["gross_media_cost", "net_media_cost", "spend_amount"]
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
    """Run Radio Silver as a Python script task."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source-path", required=True)
    parser.add_argument("--campaign-table", required=True)
    parser.add_argument("--province-banner-table", required=True)
    parser.add_argument("--silver-table", required=True)
    parser.add_argument("--quarantine-table", required=True)
    parser.add_argument("--audit-table")
    args = parser.parse_args()

    logger = get_logger(PIPELINE, LAYER, TASK)
    spark = SparkSession.builder.appName("Media Silver - Radio").getOrCreate()

    try:
        logger.info("Starting Radio Silver cleaning")
        spark.conf.set("spark.sql.legacy.timeParserPolicy", "CORRECTED")

        raw = read_radio_csv(spark, args.source_path)
        campaign_master = spark.table(args.campaign_table)
        province_banner = spark.table(args.province_banner_table)
        silver, quarantine = clean_radio(raw, campaign_master, province_banner)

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
        logger.exception("Radio Silver task failed")
        if args.audit_table:
            try:
                write_audit(
                    spark, args.audit_table, PIPELINE, LAYER, TASK,
                    "FAILED", 0, str(error),
                )
            except Exception:
                logger.exception("Could not write the Radio Silver failure audit")
        raise

    finally:
        spark.stop()


if __name__ == "__main__":
    main()