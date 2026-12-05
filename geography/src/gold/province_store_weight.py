
# Databricks notebook source

"""
Calculate store weights within each province.

Each province's store weights must sum to 100%.
The weights will be used to allocate provincial media spend.
"""

from pyspark.sql import functions as F
from pyspark.sql.window import Window

from utils.logger import get_logger
from utils.audit import write_audit

dbutils.widgets.text("catalog", "")
catalog = dbutils.widgets.get("catalog")

logger = get_logger("geography", "gold", "province_store_weight")
row_count = 0

try:
    logger.info("Province store weight calculation started")

    if not catalog:
        raise ValueError("Catalog name is required")

    source = f"{catalog}.silver.store_population_allocation"
    target = f"{catalog}.gold.province_store_weight"

    # Read store-level allocated population from Silver.
    df = spark.table(source)

    # Check that all store population values are valid.
    if df.filter(
        F.col("store_population").isNull()
        | F.isnan("store_population")
        | (F.col("store_population") < 0)
    ).limit(1).count():
        raise ValueError("Invalid store population values")

    # Calculate total allocated store population per province.
    province_window = Window.partitionBy("province_id")

    df = df.withColumn(
        "province_store_population",
        F.sum("store_population").over(province_window)
    )

    # Prevent division by zero.
    if df.filter(
        F.col("province_store_population") <= 0
    ).limit(1).count():
        raise ValueError("Province store population must be positive")

    # Normalize store population to a percentage within its province.
    result = (
        df.withColumn(
            "store_weight",
            F.col("store_population")
            / F.col("province_store_population")
            * F.lit(100.0)
        )
        .select(
            "store_id",
            "city_name",
            "province_id",
            "province_name",
            "fsa",
            "store_weight"
        )
    )

    row_count = result.count()

    if row_count == 0:
        raise ValueError("No store weights were calculated")

    # Store the calculated weights as a Gold Delta table.
    (
        result.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(target)
    )

    logger.info("Calculated weights for %s stores", row_count)

    write_audit(
        spark, f"{catalog}.control.pipeline_audit",
        "geography", "gold", "province_store_weight",
        "SUCCESS", row_count
    )

except Exception:
    logger.exception("Province store weight calculation failed")
    raise
