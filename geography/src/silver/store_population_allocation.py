# Databricks notebook source

"""
PURPOSE:
    Allocate FSA population to individual stores based on store size.

FORMULA:
    Store Population = FSA Population *
        (Store Size / Total Store Size within the Province-FSA)

INPUT TABLES:
    silver.store_master_clean
    silver.fsa_population
    silver.province_clean

OUTPUT TABLE:
    silver.store_population_allocation

VALIDATIONS:
    1. Store FSA Population Mapping:
       Ensure every store has a corresponding FSA population.
       Prevent stores from being silently removed during joins.

    2. Total Store Size:
       Ensure the total store size within each province-FSA
       is positive and not NULL to prevent invalid calculations.
"""

from utils.logger import get_logger
from utils.audit import write_audit


# Retrieve the catalog name from the Databricks workflow.
dbutils.widgets.text("catalog", "")
catalog = dbutils.widgets.get("catalog")

logger = get_logger("geography", "silver", "store_population_allocation")


try:
    logger.info("Store population allocation started")

    # -----------------------------------------------------
    # VALIDATION 1: STORE FSA POPULATION MAPPING
    # -----------------------------------------------------

    # Match Store Master province with province_name to obtain province_id.
    # Match province_id and FSA code to retrieve the FSA population.
    #
    # LEFT JOIN retains unmatched stores, allowing us to identify
    # stores with missing province mappings or FSA population.
    #
    # This prevents stores from being silently excluded during
    # the INNER JOIN used for population allocation.

    if spark.sql(f"""
        SELECT s.store_id, s.province, s.fsa
        FROM {catalog}.silver.store_master_clean s
        LEFT JOIN {catalog}.silver.province_clean p
            ON LOWER(TRIM(s.province)) = LOWER(TRIM(p.province_name))
        LEFT JOIN {catalog}.silver.fsa_population f
            ON p.province_id = f.province_id
            AND UPPER(s.fsa) = UPPER(f.fsa_code)
        WHERE f.fsa_population IS NULL
    """).take(1):
        raise ValueError("Stores without matching FSA population")


    # -----------------------------------------------------
    # VALIDATION 2: TOTAL STORE SIZE
    # -----------------------------------------------------

    # Calculate the combined store size within each province-FSA.
    #
    # The total store size is the denominator in the population
    # allocation formula. Reject zero, negative or NULL totals
    # to prevent invalid population calculations.

    if spark.sql(f"""
        SELECT p.province_id, s.fsa
        FROM {catalog}.silver.store_master_clean s
        INNER JOIN {catalog}.silver.province_clean p
            ON LOWER(TRIM(s.province)) = LOWER(TRIM(p.province_name))
        GROUP BY p.province_id, s.fsa
        HAVING SUM(s.store_size) <= 0
            OR SUM(s.store_size) IS NULL
    """).take(1):
        raise ValueError("Province-FSA has invalid total store size")


    # -----------------------------------------------------
    # STORE POPULATION ALLOCATION
    # -----------------------------------------------------

    # Match each store with its province_id.
    #
    # Calculate the total store size within each province-FSA
    # using SUM() OVER (PARTITION BY).
    # This retains individual store records while calculating
    # the combined store size.
    #
    # Join with FSA population using province_id and FSA code.
    # Allocate population based on each store's proportion
    # of the total store size within its province-FSA.

    result = spark.sql(f"""
        WITH store_data AS (
            SELECT
                s.store_id,
                s.city AS city_name,
                p.province_id,
                s.province AS province_name,
                s.fsa,
                s.store_size,
                SUM(s.store_size) OVER (
                    PARTITION BY p.province_id, s.fsa
                ) AS total_fsa_store_size
            FROM {catalog}.silver.store_master_clean s
            INNER JOIN {catalog}.silver.province_clean p
                ON LOWER(TRIM(s.province)) = LOWER(TRIM(p.province_name))
        )

        SELECT
            s.store_id,
            s.city_name,
            s.province_id,
            s.province_name,
            s.fsa,
            f.fsa_population * s.store_size
                / s.total_fsa_store_size AS store_population
        FROM store_data s
        INNER JOIN {catalog}.silver.fsa_population f
            ON s.province_id = f.province_id
            AND UPPER(s.fsa) = UPPER(f.fsa_code)
    """)


    # -----------------------------------------------------
    # SAVE SILVER DELTA TABLE
    # -----------------------------------------------------

    # Replace the previous store population allocation with
    # the latest calculated population whenever a source changes.

    (
        result.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(f"{catalog}.silver.store_population_allocation")
    )


    # -----------------------------------------------------
    # SUCCESS LOGGING AND AUDITING
    # -----------------------------------------------------

    # Count the number of store population records generated.
    row_count = result.count()

    logger.info("Store population calculated: %s rows", row_count)

    # Record successful execution and processed row count.
    write_audit(
        spark,
        f"{catalog}.control.pipeline_audit",
        "geography",
        "silver",
        "store_population_allocation",
        "SUCCESS",
        row_count
    )


except Exception:

    # Log the exception and propagate the error so that
    # Databricks marks the workflow task as failed.
    logger.exception("Store population allocation failed")
    raise