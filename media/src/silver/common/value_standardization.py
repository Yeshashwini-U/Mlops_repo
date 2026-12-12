"""Standardize dates, currency, and spend values in Media Silver.

Purpose
    Apply the configured date and spend rules across the media platforms.

Input
    A PySpark DataFrame with standardized column names and the rules in
    config/media.yml.

Output
    DataFrames with standardized values and status columns. The spend-spike
    check returns flagged records with their comparison baseline.

Operations
    1. Standardize currency labels, parse spend dates, and assign fiscal years.
    2. Parse amount fields and keep their source text for review.
    3. Fill missing values using configured defaults and flag negative spend.
    4. Convert eligible spend to CAD using fiscal-year exchange rates.
    5. Identify spend spikes using the median for each comparison group.
"""

from pathlib import Path

import yaml
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from media.src.silver.common.column_standardization import MEDIA_CONFIG


def standardize_values(
    df: DataFrame,
    config_path: str | Path = MEDIA_CONFIG,
) -> DataFrame:
    """Standardize currency labels and assign fiscal years to parsed dates."""
    config = _load_config(config_path)
    rules = config["value_standardization"]
    aliases = rules["currency_aliases"]

    currency_lookup = F.create_map(
        *(F.lit(value) for pair in aliases.items() for value in pair)
    )
    currency = F.col("currency_code")
    standardized = df.withColumn(
        "currency_code",
        F.coalesce(F.element_at(currency_lookup, F.upper(currency)), currency),
    )

    return standardize_dates(
        standardized,
        rules["date_formats"],
        config["fiscal_calendar"]["years"],
    )


def standardize_dates(
    df: DataFrame,
    formats_by_platform: dict,
    fiscal_years: list,
) -> DataFrame:
    """Parse spend dates and use day-first formatting for ambiguous slash dates."""
    raw_date = F.col("spend_date_raw")
    candidates = [
        F.when(
            F.col("source_platform") == platform,
            F.try_to_timestamp(raw_date, F.lit(date_format)).cast("date"),
        )
        for platform, formats in formats_by_platform.items()
        for date_format in formats
    ]

    # Retain the source text and count distinct successful parses.
    parsed = df.withColumnRenamed("spend_date", "spend_date_raw").withColumn(
        "_date_candidates",
        F.array_distinct(F.array_compact(F.array(*candidates))),
    )

    candidate_count = F.size("_date_candidates")
    day_first_date = F.when(
        raw_date.rlike(r"^[0-9]{1,2}/[0-9]{1,2}/[0-9]{4}$"),
        F.try_to_timestamp(raw_date, F.lit("d/M/yyyy")).cast("date"),
    )

    parsed = parsed.withColumn(
        "spend_date",
        F.when(candidate_count == 1, F.get("_date_candidates", 0))
        .when(candidate_count > 1, day_first_date),
    )

    spend_date = F.col("spend_date")
    fiscal_year = F.coalesce(
        *[
            F.when(
                spend_date.between(
                    F.lit(year["start_date"]).cast("date"),
                    F.lit(year["end_date"]).cast("date"),
                ),
                F.lit(year["fiscal_year"]),
            )
            for year in fiscal_years
        ]
    )

    return (
        parsed.withColumn("fiscal_year", fiscal_year)
        .withColumn(
            "date_status",
            F.when(raw_date.isNull(), "missing")
            .when((candidate_count > 1) & spend_date.isNull(), "ambiguous")
            .when(spend_date.isNull(), "invalid")
            .when(F.col("fiscal_year").isNull(), "out_of_fiscal_range")
            .otherwise("valid"),
        )
        .drop("_date_candidates")
    )


def standardize_amounts(
    df: DataFrame,
    platform: str,
    config_path: str | Path = MEDIA_CONFIG,
) -> DataFrame:
    """Parse configured amount fields and retain the input text for quarantine."""
    rules = _load_config(config_path)["value_standardization"]
    amount_formats = rules["amount_formats"][platform]

    for name, amount_format in amount_formats.items():
        raw_name = f"{name}_raw"
        candidate_name = f"_{name}_candidate"
        status_name = f"{name}_status"
        target_type = amount_format["target_type"]

        raw_amount = F.col(raw_name)
        stripped_amount = F.regexp_replace(
            raw_amount, amount_format["prefix_pattern"], "$1"
        )

        # Check the amount format before removing commas and casting.
        df = (
            df.withColumnRenamed(name, raw_name)
            .withColumn(
                candidate_name,
                F.when(
                    stripped_amount.rlike(amount_format["number_pattern"]),
                    F.regexp_replace(stripped_amount, ",", ""),
                ),
            )
            .withColumn(
                name,
                F.expr(f"try_cast(`{candidate_name}` AS {target_type})"),
            )
            .withColumn(
                status_name,
                F.when(raw_amount.isNull(), "missing")
                .when(F.col(name).isNull(), "invalid")
                .otherwise("valid"),
            )
            .drop(candidate_name)
        )

    return df


def apply_spend_rules(
    df: DataFrame,
    amount_columns: list[str],
    config_path: str | Path = MEDIA_CONFIG,
) -> DataFrame:
    """Fill missing currency and spend values and flag negative spend."""
    rules = _load_config(config_path)["value_standardization"]
    defaults = rules["spend_defaults"]

    df = df.withColumn(
        "currency_code",
        F.coalesce(F.col("currency_code"), F.lit(defaults["missing_currency"])),
    )

    for name in amount_columns:
        status_name = f"{name}_status"
        default_amount = F.lit(defaults["missing_amount"]).cast(
            df.schema[name].dataType
        )

        df = (
            df.withColumn(
                name,
                F.when(F.col(status_name) == "missing", default_amount)
                .otherwise(F.col(name)),
            )
            .withColumn(
                status_name,
                F.when(F.col(name) < 0, "negative").otherwise(F.col(status_name)),
            )
        )

    return df


def convert_spend_to_cad(
    df: DataFrame,
    config_path: str | Path = MEDIA_CONFIG,
) -> DataFrame:
    """Convert eligible spend at the configured fiscal-year exchange rate."""
    config = _load_config(config_path)
    fx = config["value_standardization"]["fx_conversion"]
    target_currency = fx["target_currency"]
    convertible_currencies = fx["convertible_currencies"]

    currency = F.col("currency_code")
    fiscal_year = F.col("fiscal_year")
    rate_cases = []

    for period in config["fiscal_calendar"]["years"]:
        year = period["fiscal_year"]

        for source_currency in convertible_currencies:
            configured_rate = fx["fixed_rates"][year][source_currency]
            rate_cases.append(
                F.when(
                    (fiscal_year == year) & (currency == source_currency),
                    F.lit(str(configured_rate)).cast("decimal(18,8)"),
                )
            )

    eligible = currency.isin(*convertible_currencies) & (F.col("spend_amount") >= 0)
    rate = F.col("_cad_rate")
    converted_amount = F.col("_cad_amount")

    # Keep the amount and currency that entered the conversion step.
    checked = (
        df.withColumn("currency_before_fx", currency)
        .withColumn("amount_before_fx", F.col("spend_amount"))
        .withColumn("_cad_rate", F.coalesce(*rate_cases))
        .withColumn(
            "_cad_amount",
            F.when(
                eligible & (rate > 0),
                F.expr(
                    "try_cast(round(spend_amount * _cad_rate, 2) AS DECIMAL(18, 2))"
                ),
            ),
        )
    )

    return (
        checked.withColumn(
            "fx_quarantine_reason",
            F.when(
                ~F.col("currency_before_fx").isin(
                    target_currency, *convertible_currencies
                ),
                "currency_unsupported",
            )
            .when(
                eligible & (rate.isNull() | (rate <= 0)),
                "fx_rate_missing",
            )
            .when(eligible & converted_amount.isNull(), "fx_amount_invalid"),
        )
        .withColumn(
            "spend_amount",
            F.coalesce(converted_amount, F.col("amount_before_fx")),
        )
        .withColumn(
            "currency_code",
            F.when(converted_amount.isNotNull(), target_currency)
            .otherwise(F.col("currency_before_fx")),
        )
        .drop("_cad_rate", "_cad_amount")
    )


def identify_spend_spikes(
    df: DataFrame,
    group_columns: list[str],
    amount_column: str,
    multiplier: float,
    min_records: int,
) -> DataFrame:
    """Flag positive spend that exceeds the configured multiple of its group median."""
    amount = F.col(amount_column)
    positive_spend = df.filter(amount > 0)

    baseline = positive_spend.groupBy(*group_columns).agg(
        F.count("*").alias("baseline_records"),
        F.percentile_approx(amount, 0.5).alias("median_spend"),
    )

    median_spend = F.col("median_spend")
    return (
        positive_spend.join(baseline, group_columns, "inner")
        .filter(
            (F.col("baseline_records") >= min_records)
            & (amount > median_spend * multiplier)
        )
        .withColumn("multiple_of_median", F.round(amount / median_spend, 2))
    )


def _load_config(config_path: str | Path) -> dict:
    """Read the media configuration for the current transformation."""
    with Path(config_path).open(encoding="utf-8") as config_file:
        return yaml.safe_load(config_file)