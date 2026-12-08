"""Standardize media columns and match campaign and geography values."""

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
    with Path(config_path).open(encoding="utf-8") as config_file:
        config = yaml.safe_load(config_file)["column_standardization"]

    platform_config = config["platforms"].get(platform)
    if platform_config is None:
        raise ValueError(f"Unsupported media platform: {platform}")

    mapping = config["common_rename"] | platform_config["rename"]
    output_names = [mapping.get(name, name) for name in df.columns]
    duplicates = sorted(
        name for name, count in Counter(output_names).items() if count > 1
    )
    if duplicates:
        raise ValueError(f"Duplicate columns after renaming {platform}: {duplicates}")

    standardized = df.toDF(*output_names).withColumn(
        "source_platform", F.lit(platform)
    )

    required = set(config["common_required"]) | set(platform_config["required"])
    missing = sorted(required - set(standardized.columns))
    if missing:
        raise ValueError(f"{platform} is missing required columns: {missing}")

    return standardized


def standardize_campaigns(
    df: DataFrame,
    campaign_master: DataFrame,
    config_path: str | Path = MEDIA_CONFIG,
) -> DataFrame:
    """Keep exact campaign matches and apply confirmed formatting fixes."""
    with Path(config_path).open(encoding="utf-8") as config_file:
        rule = yaml.safe_load(config_file)["value_standardization"]["campaign_lookup"]

    keys = (
        campaign_master.select(F.trim(F.col(rule["master_key"])).alias("_master_id"))
        .filter(F.col("_master_id").isNotNull() & (F.col("_master_id") != ""))
        .distinct()
    )
    exact = keys.select(F.col("_master_id").alias("_exact_id"))
    candidates = keys.select(F.col("_master_id").alias("_confirmed_id"))

    original = F.col("campaign_id_raw")
    checked = df.withColumnRenamed("campaign_id", "campaign_id_raw")
    checked = checked.join(exact, original == F.col("_exact_id"), "left")

    candidate = F.when(
        F.col("_exact_id").isNull() & original.rlike(rule["source_pattern"]),
        F.regexp_replace(original, rule["replace_pattern"], rule["replacement"]),
    )
    checked = checked.join(
        candidates, candidate == F.col("_confirmed_id"), "left"
    )

    return (
        checked.withColumn(
            "campaign_id",
            F.coalesce(F.col("_exact_id"), F.col("_confirmed_id"), original),
        )
        .withColumn(
            "campaign_id_status",
            F.when(F.col("_exact_id").isNotNull(), "exact")
            .when(F.col("_confirmed_id").isNotNull(), "standardized")
            .otherwise("unmatched"),
        )
        .drop("_exact_id", "_confirmed_id")
    )


def standardize_campaign_names(
    df: DataFrame,
    campaign_master: DataFrame,
    config_path: str | Path = MEDIA_CONFIG,
) -> DataFrame:
    """Use the official name for each confirmed campaign ID."""
    with Path(config_path).open(encoding="utf-8") as config_file:
        rule = yaml.safe_load(config_file)["value_standardization"]["campaign_lookup"]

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
    with Path(config_path).open(encoding="utf-8") as config_file:
        rules = yaml.safe_load(config_file)["value_standardization"]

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
    province_lookup = province_names.unionByName(province_codes)
    banner_lookup = reference.select(
        F.lower("official_banner").alias("banner_key"),
        "official_banner",
    )

    # A key must resolve to one official name for the join to preserve row counts.
    province_lookup = _unique_name_lookup(province_lookup, "province_key", "official_province")
    banner_lookup = _unique_name_lookup(banner_lookup, "banner_key", "official_banner")

    checked = (
        df.withColumnRenamed("province", "province_raw")
        .withColumnRenamed("banner", "banner_raw")
        .withColumn("province_key", _alias_key("province_raw", rules["province_aliases"]))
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
    """Check standardized province and banner names against allowed pairs."""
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


def _alias_key(column_name: str, aliases: dict[str, str]) -> Column:
    key = F.lower(F.trim(F.col(column_name)))
    if not aliases:
        return key

    lookup = F.create_map(
        *(F.lit(value) for item in aliases.items() for value in item)
    )
    return F.coalesce(F.lower(F.element_at(lookup, key)), key)


def _unique_name_lookup(df: DataFrame, key: str, name: str) -> DataFrame:
    lookup = df.filter(
        F.col(key).isNotNull() & (F.col(key) != "")
        & F.col(name).isNotNull() & (F.col(name) != "")
    ).distinct()

    if lookup.groupBy(key).count().filter(F.col("count") > 1).take(1):
        raise ValueError(f"Reference contains conflicting names for {key}")

    return lookup
