# Databricks notebook source

"""
PURPOSE:
    Calculate the percentage weight of each store within its province.
    These weights are used to allocate province-level media expenditure.
    Retain the store banner for downstream Media processing.

FORMULA:
    Store Weight = (Store Population / Total Province Store Population) * 100

INPUT TABLE:
    silver.store_population_allocation

OUTPUT TABLE:
    gold.province_store_weight

OUTPUT COLUMNS:
    store_id
    city_name
    province_id
    province_name
    fsa
    banner
    store_weight

VALIDATIONS:
    1. Store population must not contain NULL, NaN or negative values.
    2. Total allocated store population within each province must be positive.
    3. At least one store weight must be calculated.
"""

from utils.logger import get_logger
from utils.audit import write_audit


# Retrieve the catalog name from the Databricks workflow.
dbutils.widgets.text("catalog", "")
catalog = dbutils.widgets.get("catalog")

logger = get_logger("geography", "gold", "province_store_weight")


try:
    logger.info("Province store weight calculation started")

    # -----------------------------------------------------
    # VALIDATION 1: STORE POPULATION
    # -----------------------------------------------------

    # Reject NULL, NaN and negative store population values
    # because they would produce invalid store weights.
    if spark.sql(f"""
        SELECT store_id, store_population
        FROM {catalog}.silver.store_population_allocation
        WHERE store_population IS NULL
            OR ISNAN(store_population)
            OR store_population < 0
    """).take(1):
        raise ValueError("Invalid store population values")

    # -----------------------------------------------------
    # VALIDATION 2: TOTAL PROVINCE STORE POPULATION
    # -----------------------------------------------------

    # Calculate the total allocated store population per province.
    # Reject zero or negative totals to prevent invalid division.
    if spark.sql(f"""
        SELECT province_id
        FROM {catalog}.silver.store_population_allocation
        GROUP BY province_id
        HAVING SUM(store_population) <= 0
    """).take(1):
        raise ValueError("Province store population must be positive")

    # -----------------------------------------------------
    # STORE WEIGHT CALCULATION
    # -----------------------------------------------------

    # Calculate the total allocated store population within
    # each province using a window function.
    #
    # Divide each store's population by its province total
    # and multiply by 100 to obtain its percentage weight.
    #
    # Retain banner as a descriptive store attribute.

    result = spark.sql(f"""
        SELECT
            store_id,
            city_name,
            province_id,
            province_name,
            fsa,
            banner,
            store_population * 100.0 /
                SUM(store_population) OVER (
                    PARTITION BY province_id
                ) AS store_weight
        FROM {catalog}.silver.store_population_allocation
    """)

    # -----------------------------------------------------
    # VALIDATION 3: OUTPUT RECORD AVAILABILITY
    # -----------------------------------------------------

    # Prevent an empty store weight table from being saved.
    row_count = result.count()

    if row_count == 0:
        raise ValueError("No store weights were calculated")

    # -----------------------------------------------------
    # SAVE GOLD DELTA TABLE
    # -----------------------------------------------------

    # Replace the previous Gold table with the latest store weights.
    #
    # overwriteSchema allows the new banner column
    # to be included in the existing Delta table.

    (
        result.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(f"{catalog}.gold.province_store_weight")
    )

    # -----------------------------------------------------
    # SUCCESS LOGGING AND AUDITING
    # -----------------------------------------------------

    # Record successful execution and the number of stores processed.
    logger.info("Calculated weights for %s stores", row_count)

    write_audit(
        spark,
        f"{catalog}.control.pipeline_audit",
        "geography",
        "gold",
        "province_store_weight",
        "SUCCESS",
        row_count
    )


except Exception:

    # Log the exception and mark the workflow task as failed.
    logger.exception("Province store weight calculation failed")
    raise