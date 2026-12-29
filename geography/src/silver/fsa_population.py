# Databricks notebook source

"""
PURPOSE:
    Allocate city population to FSAs based on occupied dwellings.

FORMULA:
    Allocated FSA Population = City Population *
        (FSA Occupied Dwellings / Total City FSA Dwellings)

INPUT TABLES:
    silver.city_population
    silver.city_fsa_clean

OUTPUT TABLE:
    silver.fsa_population

VALIDATIONS:
    1. Ensure every City-FSA city_id exists in city_population.
    2. Ensure total occupied dwellings within each city are positive.
"""

from utils.logger import get_logger
from utils.audit import write_audit

# Retrieve the catalog name from the Databricks workflow.
dbutils.widgets.text("catalog", "")
catalog = dbutils.widgets.get("catalog")

logger = get_logger("geography", "silver", "fsa_population")

try:
    logger.info("FSA population allocation started")

    # -----------------------------------------------------
    # VALIDATION 1: UNKNOWN CITY IDs
    # -----------------------------------------------------

    # Ensure every city_id in city_fsa_clean has a corresponding
    # city_id in city_population before allocating population.
    if spark.sql(f"""
        SELECT f.city_id
        FROM {catalog}.silver.city_fsa_clean f
        LEFT ANTI JOIN {catalog}.silver.city_population c
            ON f.city_id = c.city_id
    """).take(1):
        raise ValueError("City-FSA mappings contain unknown city IDs")

    # -----------------------------------------------------
    # VALIDATION 2: TOTAL FSA DWELLINGS
    # -----------------------------------------------------

    # Ensure the total occupied dwellings across FSAs
    # within each city is greater than zero.
    # This prevents division by zero during allocation.
    if spark.sql(f"""
        SELECT city_id
        FROM {catalog}.silver.city_fsa_clean
        GROUP BY city_id
        HAVING SUM(occupied_dwellings) <= 0
    """).take(1):
        raise ValueError("City has nonpositive FSA dwelling total")

    # -----------------------------------------------------
    # FSA POPULATION ALLOCATION
    # -----------------------------------------------------

    # Calculate the total FSA dwellings within each city.
    # Allocate city population based on each FSA's dwelling share.
    #
    # If an FSA belongs to multiple cities, combine their allocated
    # populations using province_id and fsa_code.
    result = spark.sql(f"""
        WITH fsa_data AS (
            SELECT
                city_id,
                fsa_code,
                occupied_dwellings,
                SUM(occupied_dwellings) OVER (
                    PARTITION BY city_id
                ) AS total_city_fsa_dwellings
            FROM {catalog}.silver.city_fsa_clean
        )

        SELECT
            c.province_id,
            f.fsa_code,
            SUM(
                c.city_population * f.occupied_dwellings
                / f.total_city_fsa_dwellings
            ) AS fsa_population
        FROM fsa_data f
        INNER JOIN {catalog}.silver.city_population c
            ON f.city_id = c.city_id
        GROUP BY c.province_id, f.fsa_code
    """)

    # -----------------------------------------------------
    # SAVE SILVER DELTA TABLE
    # -----------------------------------------------------

    # Replace the previous FSA population data with
    # the latest calculated population.
    (
        result.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(f"{catalog}.silver.fsa_population")
    )

    # -----------------------------------------------------
    # SUCCESS LOGGING AND AUDITING
    # -----------------------------------------------------

    # Record the number of FSA population records generated.
    row_count = result.count()

    logger.info("FSA population calculated: %s rows", row_count)

    write_audit(
        spark, f"{catalog}.control.pipeline_audit",
        "geography", "silver", "fsa_population",
        "SUCCESS", row_count
    )

except Exception:

    # Log the error and mark the workflow task as failed.
    logger.exception("FSA population allocation failed")
    raise
