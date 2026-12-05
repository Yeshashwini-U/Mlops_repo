
# Databricks notebook source

"""Allocate city population to FSAs using occupied dwellings."""

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from utils.logger import get_logger
from utils.audit import write_audit

dbutils.widgets.text("catalog", "")
catalog = dbutils.widgets.get("catalog")

logger = get_logger("geography", "silver", "fsa_population")

try:
    logger.info("FSA population allocation started")

    city_population = spark.table(
        f"{catalog}.silver.city_population"
    )

    city_fsa = spark.table(
        f"{catalog}.silver.city_fsa_clean"
    )

    # Check that every mapping refers to a known city.
    if city_fsa.join(
        city_population, "city_id", "left_anti"
    ).limit(1).count():
        raise ValueError("City-FSA mappings contain unknown cities")

    # Calculate each city's total dwellings across its FSAs.
    city_window = Window.partitionBy("city_id")

    df = (
        city_fsa.join(
            city_population.select(
                "city_id", "province_id", "city_population"
            ),
            "city_id"
        )
        .withColumn(
            "total_city_fsa_dwellings",
            F.sum("occupied_dwellings").over(city_window)
        )
    )

    if df.filter(
        F.col("total_city_fsa_dwellings") <= 0
    ).limit(1).count():
        raise ValueError("City has zero FSA dwelling total")

    # Allocate each city's population across its FSAs.
    allocated = df.withColumn(
        "allocated_fsa_population",
        F.col("city_population")
        * F.col("occupied_dwellings")
        / F.col("total_city_fsa_dwellings")
    )

    # Combine contributions when an FSA covers multiple cities.
    # Province ID prevents combining values across provinces.
    result = (
        allocated.groupBy("province_id", "fsa_code")
        .agg(
            F.sum("allocated_fsa_population")
            .alias("fsa_population")
        )
    )

    target = f"{catalog}.silver.fsa_population"

    (
        result.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(target)
    )

    row_count = result.count()
    logger.info("FSA population calculated: %s rows", row_count)

    write_audit(
        spark, f"{catalog}.control.pipeline_audit",
        "geography", "silver", "fsa_population",
        "SUCCESS", row_count
    )

except Exception:
    logger.exception("FSA population allocation failed")
    raise
