"""Standardize media columns and match campaign and geography values.

Purpose
    Apply the shared Silver column names and resolve media values against
    the campaign master and province-banner references.

Input
    A PySpark DataFrame, the rules in config/media.yml, and the reference
    DataFrames required by each lookup.

Output
    A DataFrame with standardized column names or matched reference values,
    depending on the function called.

Operations
    1. Rename media columns, add the source platform, and check required fields.
    2. Match campaign IDs and names against the campaign master.
    3. Resolve province and banner names and validate allowed pairs.
"""

from collections import Counter
from pathlib import Path

import yaml
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F


MEDIA_CONFIG = Path(__file__).resolve().parents[4] / "config" / "media.yml"


def standardize_columns(
    df: DataFrame,
    platform: str,
    config_path: str | Path = MEDIA_CONFIG,
) -> DataFrame:
    """Rename columns, add the source platform, and check required fields."""
    rules = _load_rules(config_path, "column_standardization")
    platform_rules = rules["platforms"].get(platform)

    if platform_rules is None:
        raise ValueError(f"Unsupported media platform: {platform}")

    # Platform-specific rename rules take precedence over shared rules.
    rename_rules = rules["common_rename"] | platform_rules["rename"]
    output_names = [rename_rules.get(name, name) for name in df.columns]

    duplicate_names = sorted(
        name for name, count in Counter(output_names).items() if count > 1
    )
    if duplicate_names:
        raise ValueError(
            f"Duplicate columns after renaming {platform}: {duplicate_names}"
        )

    standardized = df.toDF(*output_names).withColumn(
        "source_platform", F.lit(platform)
    )

    required_columns = set(rules["common_required"]) | set(platform_rules["required"])
    missing_columns = sorted(required_columns - set(standardized.columns))
    if missing_columns:
        raise ValueError(f"{platform} is missing required columns: {missing_columns}")

    return standardized


def standardize_campaigns(
    df: DataFrame,
    campaign_master: DataFrame,
    config_path: str | Path = MEDIA_CONFIG,
) -> DataFrame:
    """Keep exact campaign ID matches and use corrections confirmed by the master."""
    rule = _load_rules(config_path, "value_standardization")["campaign_lookup"]

    master_ids = (
        campaign_master.select(F.trim(F.col(rule["master_key"])).alias("_master_id"))
        .filter(F.col("_master_id").isNotNull() & (F.col("_master_id") != ""))
        .distinct()
    )
    exact_ids = master_ids.select(F.col("_master_id").alias("_exact_id"))
    confirmed_ids = master_ids.select(F.col("_master_id").alias("_confirmed_id"))

    raw_id = F.col("campaign_id_raw")
    exact_id = F.col("_exact_id")
    confirmed_id = F.col("_confirmed_id")

    checked = df.withColumnRenamed("campaign_id", "campaign_id_raw").join(
        exact_ids, raw_id == exact_id, "left"
    )

    # Try the configured correction only when the original ID has no exact match.
    corrected_id = F.when(
        exact_id.isNull() & raw_id.rlike(rule["source_pattern"]),
        F.regexp_replace(raw_id, rule["replace_pattern"], rule["replacement"]),
    )
    checked = checked.join(confirmed_ids, corrected_id == confirmed_id, "left")

    return (
        checked.withColumn("campaign_id", F.coalesce(exact_id, confirmed_id, raw_id))
        .withColumn(
            "campaign_id_status",
            F.when(exact_id.isNotNull(), "exact")
            .when(confirmed_id.isNotNull(), "standardized")
            .otherwise("unmatched"),
        )
        .drop("_exact_id", "_confirmed_id")
    )


def standardize_campaign_names(
    df: DataFrame,
    campaign_master: DataFrame,
    config_path: str | Path = MEDIA_CONFIG,
) -> DataFrame:
    """Use the official campaign name when the standardized ID matches."""
    rule = _load_rules(config_path, "value_standardization")["campaign_lookup"]

    names = campaign_master.select(
        F.trim(F.col(rule["master_key"])).alias("campaign_id"),
        F.trim(F.col(rule["master_name"])).alias("_official_campaign_name"),
    )
    names = _unique_name_lookup(names, "campaign_id", "_official_campaign_name")

    return (
        df.withColumnRenamed("campaign_name", "campaign_name_raw")
        .join(names, "campaign_id", "left")
        .withColumn(
            "campaign_name",
            F.coalesce("_official_campaign_name", "campaign_name_raw"),
        )
        .drop("_official_campaign_name")
    )


def standardize_province_banner(
    df: DataFrame,
    province_banner: DataFrame,
    config_path: str | Path = MEDIA_CONFIG,
) -> DataFrame:
    """Resolve province codes and aliases to official province and banner names."""
    rules = _load_rules(config_path, "value_standardization")

    reference = province_banner.select(
        F.trim("Province").alias("official_province"),
        F.trim("Banner").alias("official_banner"),
        F.lower(F.trim("Province_Code")).alias("province_key"),
    )

    province_names = reference.select(
        F.lower("official_province").alias("province_key"),
        "official_province",
    )
    province_codes = reference.select("province_key", "official_province")
    banner_names = reference.select(
        F.lower("official_banner").alias("banner_key"),
        "official_banner",
    )

    # A lookup key must resolve to one official name to avoid multiplying rows.
    province_lookup = _unique_name_lookup(
        province_names.unionByName(province_codes),
        "province_key",
        "official_province",
    )
    banner_lookup = _unique_name_lookup(banner_names, "banner_key", "official_banner")

    checked = (
        df.withColumnRenamed("province", "province_raw")
        .withColumnRenamed("banner", "banner_raw")
        .withColumn(
            "province_key", _alias_key("province_raw", rules["province_aliases"])
        )
        .withColumn("banner_key", _alias_key("banner_raw", rules["banner_aliases"]))
        .join(province_lookup, "province_key", "left")
        .join(banner_lookup, "banner_key", "left")
    )

    return (
        checked.withColumn("province_ok", F.col("official_province").isNotNull())
        .withColumn("banner_ok", F.col("official_banner").isNotNull())
        .withColumn("province", F.coalesce("official_province", "province_raw"))
        .withColumn("banner", F.coalesce("official_banner", "banner_raw"))
        .drop("province_key", "banner_key", "official_province", "official_banner")
    )


def validate_province_banner_pair(
    df: DataFrame,
    province_banner: DataFrame,
) -> DataFrame:
    """Flag whether each standardized province and banner pair is allowed."""
    keys = ["_province_key", "_banner_key"]

    allowed_pairs = (
        province_banner.select(
            F.lower(F.trim("Province")).alias("_province_key"),
            F.lower(F.trim("Banner")).alias("_banner_key"),
        )
        .dropna(subset=keys)
        .distinct()
        .withColumn("province_banner_pair_ok", F.lit(True))
    )

    return (
        df.withColumn("_province_key", F.lower(F.trim("province")))
        .withColumn("_banner_key", F.lower(F.trim("banner")))
        .join(allowed_pairs, keys, "left")
        .fillna(False, subset=["province_banner_pair_ok"])
        .drop(*keys)
    )


def _load_rules(config_path: str | Path, section: str) -> dict:
    """Load one section of the media configuration."""
    with Path(config_path).open(encoding="utf-8") as config_file:
        return yaml.safe_load(config_file)[section]


def _alias_key(column_name: str, aliases: dict[str, str]) -> Column:
    """Normalize a lookup key and use its configured alias when available."""
    key = F.lower(F.trim(F.col(column_name)))
    if not aliases:
        return key

    lookup = F.create_map(
        *(F.lit(value) for pair in aliases.items() for value in pair)
    )
    return F.coalesce(F.lower(F.element_at(lookup, key)), key)


def _unique_name_lookup(df: DataFrame, key: str, name: str) -> DataFrame:
    """Remove empty and duplicate pairs and reject keys with conflicting names."""
    key_column = F.col(key)
    name_column = F.col(name)

    lookup = df.filter(
        key_column.isNotNull()
        & (key_column != "")
        & name_column.isNotNull()
        & (name_column != "")
    ).distinct()

    conflicts = lookup.groupBy(key).count().filter(F.col("count") > 1)
    if conflicts.take(1):
        raise ValueError(f"Reference contains conflicting names for {key}")

    return lookup