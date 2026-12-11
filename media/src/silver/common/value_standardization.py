"""Parse dates, standardize currency labels, and process spend values."""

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
    with Path(config_path).open(encoding="utf-8") as config_file:
        config = yaml.safe_load(config_file)

    settings = config["value_standardization"]
    aliases = settings["currency_aliases"]
    lookup = F.create_map(
        *(F.lit(value) for pair in aliases.items() for value in pair)
    )
    currency = F.col("currency_code")
    cleaned = df.withColumn(
        "currency_code",
        F.coalesce(F.element_at(lookup, F.upper(currency)), currency),
    )

    return standardize_dates(
        cleaned,
        settings["date_formats"],
        config["fiscal_calendar"]["years"],
    )


def standardize_dates(
    df: DataFrame,
    formats_by_platform: dict,
    fiscal_years: list,
) -> DataFrame:
    """Prefer day-first for ambiguous slash dates and assign fiscal years."""
    original = F.col("spend_date_raw")
    candidates = [
        F.when(
            F.col("source_platform") == platform,
            F.try_to_timestamp(original, F.lit(date_format)).cast("date"),
        )
        for platform, formats in formats_by_platform.items()
        for date_format in formats
    ]

    parsed = df.withColumnRenamed("spend_date", "spend_date_raw").withColumn(
        "_date_candidates",
        F.array_distinct(F.array_compact(F.array(*candidates))),
    )

    candidate_count = F.size("_date_candidates")
    day_first_date = F.when(
        original.rlike(r"^[0-9]{1,2}/[0-9]{1,2}/[0-9]{4}$"),
        F.try_to_timestamp(original, F.lit("d/M/yyyy")).cast("date"),
    )

    parsed = parsed.withColumn(
        "spend_date",
        F.when(candidate_count == 1, F.get("_date_candidates", 0))
        .when(candidate_count > 1, day_first_date),
    )

    date = F.col("spend_date")
    fiscal_year = F.coalesce(
        *[
            F.when(
                date.between(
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
            F.when(original.isNull(), "missing")
            .when((candidate_count > 1) & date.isNull(), "ambiguous")
            .when(date.isNull(), "invalid")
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
    """Parse configured amount columns and keep the input text for quarantine."""
    with Path(config_path).open(encoding="utf-8") as config_file:
        rules = yaml.safe_load(config_file)["value_standardization"]["amount_formats"]

    for field, rule in rules[platform].items():
        raw_field = f"{field}_raw"
        candidate_field = f"_{field}_candidate"
        status_field = f"{field}_status"

        df = df.withColumnRenamed(field, raw_field)
        original = F.col(raw_field)
        stripped = F.regexp_replace(original, rule["prefix_pattern"], "$1")

        df = df.withColumn(
            candidate_field,
            F.when(
                stripped.rlike(rule["number_pattern"]),
                F.regexp_replace(stripped, ",", ""),
            ),
        )
        df = df.withColumn(
            field,
            F.expr(f"try_cast(`{candidate_field}` AS {rule['target_type']})"),
        )
        df = df.withColumn(
            status_field,
            F.when(original.isNull(), "missing")
            .when(F.col(field).isNull(), "invalid")
            .otherwise("valid"),
        ).drop(candidate_field)

    return df


def apply_spend_rules(
    df: DataFrame,
    amount_columns: list[str],
    config_path: str | Path = MEDIA_CONFIG,
) -> DataFrame:
    """Fill missing spend and currency values and flag negative spend."""
    with Path(config_path).open(encoding="utf-8") as config_file:
        defaults = yaml.safe_load(config_file)["value_standardization"]["spend_defaults"]

    df = df.withColumn(
        "currency_code",
        F.coalesce(F.col("currency_code"), F.lit(defaults["missing_currency"])),
    )

    for name in amount_columns:
        status = f"{name}_status"
        default_amount = F.lit(defaults["missing_amount"]).cast(df.schema[name].dataType)

        df = df.withColumn(
            name,
            F.when(F.col(status) == "missing", default_amount)
            .otherwise(F.col(name)),
        )
        df = df.withColumn(
            status,
            F.when(F.col(name) < 0, F.lit("negative"))
            .otherwise(F.col(status)),
        )

    return df


def convert_spend_to_cad(
    df: DataFrame,
    config_path: str | Path = MEDIA_CONFIG,
) -> DataFrame:
    """Convert foreign spend using the transaction's fiscal-year rate."""
    with Path(config_path).open(encoding="utf-8") as config_file:
        config = yaml.safe_load(config_file)

    fx = config["value_standardization"]["fx_conversion"]
    target = fx["target_currency"]
    currencies = fx["convertible_currencies"]

    rate_cases = []
    for period in config["fiscal_calendar"]["years"]:
        year = period["fiscal_year"]
        for currency in currencies:
            rate = fx["fixed_rates"][year][currency]
            rate_cases.append(
                F.when(
                    (F.col("fiscal_year") == year)
                    & (F.col("currency_code") == currency),
                    F.lit(str(rate)).cast("decimal(18,8)"),
                )
            )

    eligible = F.col("currency_code").isin(*currencies) & (F.col("spend_amount") >= 0)

    checked = (
        df.withColumn("currency_before_fx", F.col("currency_code"))
        .withColumn("amount_before_fx", F.col("spend_amount"))
        .withColumn("_cad_rate", F.coalesce(*rate_cases))
        .withColumn(
            "_cad_amount",
            F.when(
                eligible & (F.col("_cad_rate") > 0),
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
                ~F.col("currency_before_fx").isin(target, *currencies),
                F.lit("currency_unsupported"),
            )
            .when(
                eligible & (F.col("_cad_rate").isNull() | (F.col("_cad_rate") <= 0)),
                F.lit("fx_rate_missing"),
            )
            .when(
                eligible & F.col("_cad_amount").isNull(),
                F.lit("fx_amount_invalid"),
            ),
        )
        .withColumn("spend_amount", F.coalesce("_cad_amount", "amount_before_fx"))
        .withColumn(
            "currency_code",
            F.when(F.col("_cad_amount").isNotNull(), F.lit(target))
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
    """Return unusually large positive amounts with their comparison baseline."""
    amount = F.col(amount_column)
    positive = df.filter(amount > 0)

    baseline = positive.groupBy(*group_columns).agg(
        F.count("*").alias("baseline_records"),
        F.percentile_approx(amount, 0.5).alias("median_spend"),
    )

    return (
        positive.join(baseline, group_columns, "inner")
        .filter(
            (F.col("baseline_records") >= min_records)
            & (amount > F.col("median_spend") * multiplier)
        )
        .withColumn("multiple_of_median", F.round(amount / F.col("median_spend"), 2))
    )