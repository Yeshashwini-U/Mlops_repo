
# Databricks notebook source

"""Allocate FSA population to stores based on store size."""

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from utils.logger import get_logger
from utils.audit import write_audit

dbutils.widgets.text("catalog", "")
catalog = dbutils.widgets.get("catalog")

logger = get_logger(
    "geography", "silver", "store_population_allocation"
)

try:
    logger.info("Store population allocation started")

    stores = spark.table(
        f"{catalog}.silver.store_master_clean"
    )

    fsa = spark.table(
        f"{catalog}.silver.fsa_population"
    )

    province = spark.table(
        f"{catalog}.silver.province_clean"
    )

    # Standardize the province matching field.
    stores = stores.withColumn(
        "province_key",
        F.lower(F.trim(F.col("province")))
    )

    province = province.withColumn(
        "province_key",
        F.lower(F.trim(F.col("province_name")))
    )

    # Attach province IDs to Store Master records.
    stores = stores.join(
        province.select("province_id", "province_key"),
        "province_key",
        "left"
    )

    if stores.filter(
        F.col("province_id").isNull()
    ).limit(1).count():
        raise ValueError("Unrecognized store province values")

    # Match each store with its FSA population.
    df = stores.join(
        fsa,
        (stores.province_id == fsa.province_id)
        & (F.upper(stores.fsa) == F.upper(fsa.fsa_code)),
        "left"
    ).select(
        stores.store_id,
        stores.city.alias("city_name"),
        stores.province,
        stores.fsa,
        stores.store_size,
        stores.province_id,
        fsa.fsa_population
    )

    if df.filter(
        F.col("fsa_population").isNull()
    ).limit(1).count():
        raise ValueError("Stores without matching FSA population")

    # Calculate total store size within each province-FSA.
    fsa_window = Window.partitionBy("province_id", "fsa")

    df = df.withColumn(
        "total_fsa_store_size",
        F.sum("store_size").over(fsa_window)
    )

    if df.filter(
        F.col("total_fsa_store_size") <= 0
    ).limit(1).count():
        raise ValueError("FSA has zero total store size")

    # Allocate FSA population using each store's size share.
    result = (
        df.withColumn(
            "store_population",
            F.col("fsa_population")
            * F.col("store_size")
            / F.col("total_fsa_store_size")
        )
        .select(
            "store_id",
            "city_name",
            "province_id",
            F.col("province").alias("province_name"),
            "fsa",
            "store_population"
        )
    )

    target = f"{catalog}.silver.store_population_allocation"

    (
        result.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(target)
    )

    row_count = result.count()
    logger.info("Store population calculated: %s rows", row_count)

    write_audit(
        spark, f"{catalog}.control.pipeline_audit",
        "geography", "silver", "store_population_allocation",
        "SUCCESS", row_count
    )

except Exception:
    logger.exception("Store population allocation failed")
    raise
