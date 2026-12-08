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
    """Keep the input date, flag parse issues, and assign a fiscal year."""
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
    parsed = parsed.withColumn(
        "spend_date",
        F.when(candidate_count == 1, F.get("_date_candidates", 0)),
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
            .when(candidate_count > 1, "ambiguous")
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


def fill_fx_rates(
    fx_rates: DataFrame,
    config_path: str | Path = MEDIA_CONFIG,
) -> DataFrame:
    """Carry published exchange rates forward across fiscal calendar dates."""
    from pyspark.sql import Window
    with Path(config_path).open(encoding="utf-8") as config_file:
        years = yaml.safe_load(config_file)["fiscal_calendar"]["years"]
    start_date = min(year["start_date"] for year in years)
    end_date = max(year["end_date"] for year in years)
    keys = ["rate_date", "source_currency"]
    rates = fx_rates.select(*keys, "cad_per_unit").dropna().distinct()
    if rates.groupBy(*keys).count().filter(F.col("count") > 1).take(1):
        raise ValueError("FX reference has conflicting rates for a date and currency.")

    # Keep earlier published dates available to seed the fiscal calendar.
    first_rate_date = rates.agg(F.min("rate_date").alias("first_rate_date"))
    calendar = first_rate_date.select(
        F.explode(
            F.sequence(
                F.least(F.col("first_rate_date"), F.lit(start_date).cast("date")),
                F.lit(end_date).cast("date"),
            )
        ).alias("rate_date")
    ).crossJoin(rates.select("source_currency").distinct())

    prior_dates = (
        Window.partitionBy("source_currency")
        .orderBy("rate_date")
        .rowsBetween(Window.unboundedPreceding, Window.currentRow)
    )

    return (
        calendar.join(rates, keys, "left")
        .withColumn(
            "cad_per_unit",
            F.last("cad_per_unit", ignorenulls=True).over(prior_dates),
        )
        .filter(F.col("rate_date") >= F.lit(start_date).cast("date"))
    )


def convert_spend_to_cad(
    df: DataFrame,
    fx_rates: DataFrame,
    config_path: str | Path = MEDIA_CONFIG,
) -> DataFrame:
    """Convert supported foreign spend using date-specific CAD rates."""
    with Path(config_path).open(encoding="utf-8") as config_file:
        rule = yaml.safe_load(config_file)["value_standardization"]["fx_conversion"]

    target = rule["target_currency"]
    convertible = rule["convertible_currencies"]

    rates = (
        fx_rates.select(
            F.expr("try_cast(rate_date AS DATE)").alias("spend_date"),
            F.upper(F.trim("source_currency")).alias("currency_code"),
            F.expr("try_cast(cad_per_unit AS DECIMAL(18, 8))").alias("_cad_rate"),
        )
        .filter(
            F.col("spend_date").isNotNull()
            & F.col("currency_code").isin(*convertible)
            & (F.col("_cad_rate") > 0)
        )
        .distinct()
    )

    if rates.groupBy("spend_date", "currency_code").count().filter(
        F.col("count") > 1
    ).take(1):
        raise ValueError("FX reference has conflicting rates for a date and currency.")

    checked = (
        df.withColumn("currency_before_fx", F.col("currency_code"))
        .withColumn("amount_before_fx", F.col("spend_amount"))
        .join(rates, ["spend_date", "currency_code"], "left")
    )

    needs_fx = F.col("currency_before_fx").isin(*convertible)
    eligible = needs_fx & (F.col("spend_amount") >= 0)

    checked = checked.withColumn(
        "_cad_amount",
        F.when(
            eligible & F.col("_cad_rate").isNotNull(),
            F.expr("try_cast(round(spend_amount * _cad_rate, 2) AS DECIMAL(18, 2))"),
        ),
    )

    return (
        checked.withColumn(
            "fx_quarantine_reason",
            F.when(
                ~F.col("currency_before_fx").isin(target, *convertible),
                F.lit("currency_unsupported"),
            )
            .when(eligible & F.col("_cad_rate").isNull(), F.lit("fx_rate_missing"))
            .when(
                eligible & F.col("_cad_rate").isNotNull() & F.col("_cad_amount").isNull(),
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
