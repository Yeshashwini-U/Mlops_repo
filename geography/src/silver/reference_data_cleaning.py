
# Databricks notebook source

"""Clean and validate Geography source datasets."""

from pyspark.sql import functions as F
from utils.logger import get_logger
from utils.audit import write_audit

dbutils.widgets.text("catalog", "")
catalog = dbutils.widgets.get("catalog")

logger = get_logger("geography", "silver", "reference_data_cleaning")


def clean_table(name, numeric_columns, keys):
    """Clean one Bronze table and validate its business keys."""

    df = spark.table(f"{catalog}.bronze.{name}")

    # Remove surrounding spaces from string fields.
    for column in df.columns:
        df = df.withColumn(column, F.trim(F.col(column)))

    # Convert numerical values required for calculations.
    for column in numeric_columns:
        df = df.withColumn(
            column, F.col(column).cast("double")
        )

    # Reject missing business keys.
    for key in keys:
        if df.filter(
            F.col(key).isNull() | (F.col(key) == "")
        ).limit(1).count():
            raise ValueError(f"{name}: invalid {key}")

    # Reject duplicate business-key combinations.
    if (
        df.groupBy(*keys)
        .count()
        .filter(F.col("count") > 1)
        .limit(1)
        .count()
    ):
        raise ValueError(f"{name}: duplicate business keys")

    # Check that numeric fields contain usable values.
    for column in numeric_columns:
        if df.filter(
            F.col(column).isNull()
            | F.isnan(F.col(column))
            | (F.col(column) < 0)
        ).limit(1).count():
            raise ValueError(f"{name}: invalid {column}")

    # Save the complete cleaned dataset.
    target = f"{catalog}.silver.{name}_clean"

    (
        df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(target)
    )

    logger.info("Cleaned %s: %s rows", name, df.count())


try:
    logger.info("Reference data cleaning started")

    clean_table(
        "province",
        ["population_count"],
        ["province_id"]
    )

    clean_table(
        "city",
        ["occupied_dwellings"],
        ["city_id"]
    )

    clean_table(
        "city_fsa",
        ["occupied_dwellings"],
        ["city_id", "fsa_code"]
    )

    clean_table(
        "store_master",
        ["store_size"],
        ["store_id"]
    )

    logger.info("Reference data cleaning completed")

    write_audit(
        spark, f"{catalog}.control.pipeline_audit",
        "geography", "silver", "reference_data_cleaning",
        "SUCCESS"
    )

except Exception:
    logger.exception("Reference data cleaning failed")
    raise
