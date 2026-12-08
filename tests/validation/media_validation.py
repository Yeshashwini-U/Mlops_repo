"""Validate the expected typed Silver schema for each media platform."""

from pyspark.sql import DataFrame


COMMON_TYPES = {
    "source_record_id": "string",
    "campaign_id": "string",
    "campaign_name": "string",
    "spend_date": "date",
    "province": "string",
    "banner": "string",
    "currency_code": "string",
    "source_platform": "string",
}

PLATFORM_TYPES = {
    "Meta": {"spend_amount": "decimal(18,2)"},
    "Pinterest": {"spend_amount": "decimal(18,2)"},
    "Google Ads": {"spend_amount": "decimal(18,2)"},
    "Flyers": {
        "distribution_type": "string",
        "copies_distributed": "int",
        "distribution_cost": "decimal(18,2)",
        "printing_cost": "decimal(18,2)",
    },
    "TV": {
        "tv_network": "string",
        "spots_aired": "int",
        "gross_media_cost": "decimal(18,2)",
        "net_media_cost": "decimal(18,2)",
    },
    "Radio": {
        "radio_station": "string",
        "ad_duration_seconds": "int",
        "spots_aired": "int",
        "gross_media_cost": "decimal(18,2)",
        "net_media_cost": "decimal(18,2)",
    },
}


def expected_silver_types(platform: str) -> dict[str, str]:
    """Return the typed Silver contract for one supported platform."""
    if platform not in PLATFORM_TYPES:
        raise ValueError(f"Unsupported media platform: {platform}")
    return COMMON_TYPES | PLATFORM_TYPES[platform]


def validate_silver_schema(df: DataFrame, platform: str) -> None:
    """Raise if a Silver column is missing, extra, duplicated, or mistyped."""
    expected = expected_silver_types(platform)
    if len(df.columns) != len(set(df.columns)):
        raise ValueError(f"{platform} Silver contains duplicate column names.")

    actual = {field.name: field.dataType.simpleString() for field in df.schema.fields}
    issues = []
    missing = sorted(expected.keys() - actual.keys())
    extra = sorted(actual.keys() - expected.keys())
    if missing:
        issues.append(f"missing columns {missing}")
    if extra:
        issues.append(f"unexpected columns {extra}")

    for name in sorted(expected.keys() & actual.keys()):
        if actual[name] != expected[name]:
            issues.append(f"{name} expected {expected[name]}, got {actual[name]}")

    if issues:
        raise ValueError(f"{platform} Silver schema mismatch: " + "; ".join(issues))
