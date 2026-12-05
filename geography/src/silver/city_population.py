
# Databricks notebook source

"""Allocate province population to cities using occupied dwellings."""

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from utils.logger import get_logger
from utils.audit import write_audit

dbutils.widgets.text("catalog", "")
catalog = dbutils.widgets.get("catalog")

logger = get_logger("geography", "silver", "city_population")

try:
    logger.info("City population allocation started")

    province = spark.table(f"{catalog}.silver.province_clean")
    city = spark.table(f"{catalog}.silver.city_clean")

    # Every city must belong to a known province.
    if city.join(
        province, "province_id", "left_anti"
    ).limit(1).count():
        raise ValueError("Cities with unknown province IDs found")

    # Find total occupied dwellings within each province.
    province_window = Window.partitionBy("province_id")

    df = (
        city.join(
            province.select("province_id", "province_name",
                            "population_count"),
            "province_id"
        )
        .withColumn(
            "total_province_dwellings",
            F.sum("occupied_dwellings").over(province_window)
        )
    )

    # A zero denominator would make allocation impossible.
    if df.filter(
        F.col("total_province_dwellings") <= 0
    ).limit(1).count():
        raise ValueError("Province has zero total dwellings")

    # Distribute province population according to
    # each city's share of occupied dwellings.
    result = (
        df.withColumn(
            "city_population",
            F.col("population_count")
            * F.col("occupied_dwellings")
            / F.col("total_province_dwellings")
        )
        .select(
            "city_id",
            "city_name",
            "province_id",
            "province_name",
            "city_population"
        )
    )

    target = f"{catalog}.silver.city_population"

    (
        result.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(target)
    )

    row_count = result.count()
    logger.info("City population calculated: %s rows", row_count)

    write_audit(
        spark, f"{catalog}.control.pipeline_audit",
        "geography", "silver", "city_population",
        "SUCCESS", row_count
    )

except Exception:
    logger.exception("City population allocation failed")
    raise
