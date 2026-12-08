"""Clean and validate Meta records for Silver."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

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