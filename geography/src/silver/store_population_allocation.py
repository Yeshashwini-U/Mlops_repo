# Databricks notebook source

"""
PURPOSE:
    Allocate FSA population to individual stores based on store size
    and retain the store banner for downstream Media processing.

FORMULA:
    Store Population = FSA Population *
        (Store Size / Total Store Size within the Province-FSA)

INPUT TABLES:
    silver.store_master_clean
    silver.city_fsa_clean
    silver.city_clean
    silver.province_clean
    silver.fsa_population

OUTPUT TABLE:
    silver.store_population_allocation

OUTPUT COLUMNS:
    store_id
    city_name
    province_id
    province_name
    fsa
    banner
    store_population

VALIDATIONS:
    1. Ensure every store has a valid geographical mapping.
    2. Ensure geographical mappings do not duplicate stores.
    3. Ensure every store has a corresponding FSA population.
    4. Ensure total store size within each province-FSA
       is positive and not NULL.
"""

from utils.logger import get_logger
from utils.audit import write_audit


# Retrieve the catalog name from the Databricks workflow.
dbutils.widgets.text("catalog", "")
catalog = dbutils.widgets.get("catalog")

logger = get_logger(
    "geography",
    "silver",
    "store_population_allocation"
)


try:
    logger.info("Store population allocation started")

    # -----------------------------------------------------
    # DERIVE STORE GEOGRAPHICAL INFORMATION
    # -----------------------------------------------------

    # Store Master contains store_id, fsa, store_size and banner.
    #
    # Retrieve city and province information through
    # the existing geographical reference tables.
    #
    # Retain the banner column for downstream processing.

    store_geography = spark.sql(f"""
        SELECT DISTINCT
            s.store_id,
            c.city_id,
            c.city_name,
            c.province_id,
            p.province_name,
            UPPER(TRIM(s.fsa)) AS fsa,
            s.banner,
            s.store_size
        FROM {catalog}.silver.store_master_clean s

        LEFT JOIN {catalog}.silver.city_fsa_clean f
            ON UPPER(TRIM(s.fsa)) =
               UPPER(TRIM(f.fsa_code))

        LEFT JOIN {catalog}.silver.city_clean c
            ON f.city_id = c.city_id

        LEFT JOIN {catalog}.silver.province_clean p
            ON c.province_id = p.province_id
    """)

    store_geography.createOrReplaceTempView(
        "geo_store_mapping"
    )


    # -----------------------------------------------------
    # VALIDATION 1: STORE GEOGRAPHICAL MAPPING
    # -----------------------------------------------------

    # Ensure every store has valid city and province
    # information derived from its FSA.

    if spark.sql("""
        SELECT store_id, fsa
        FROM geo_store_mapping
        WHERE city_id IS NULL
            OR city_name IS NULL
            OR province_id IS NULL
            OR province_name IS NULL
    """).take(1):
        raise ValueError(
            "Stores without valid geographical mapping"
        )


    # -----------------------------------------------------
    # VALIDATION 2: DUPLICATE STORE MAPPING
    # -----------------------------------------------------

    # An FSA may be associated with multiple cities.
    #
    # Prevent ambiguous geographical mappings from
    # creating duplicate store records.

    if spark.sql("""
        SELECT store_id
        FROM geo_store_mapping
        GROUP BY store_id
        HAVING COUNT(*) > 1
    """).take(1):
        raise ValueError(
            "Stores have multiple geographical mappings"
        )


    # -----------------------------------------------------
    # VALIDATION 3: STORE FSA POPULATION MAPPING
    # -----------------------------------------------------

    # Ensure every store has a corresponding FSA population
    # within its mapped province.

    if spark.sql(f"""
        SELECT s.store_id, s.province_id, s.fsa
        FROM geo_store_mapping s

        LEFT JOIN {catalog}.silver.fsa_population f
            ON s.province_id = f.province_id
            AND s.fsa = UPPER(TRIM(f.fsa_code))

        WHERE f.fsa_population IS NULL
    """).take(1):
        raise ValueError(
            "Stores without matching FSA population"
        )


    # -----------------------------------------------------
    # VALIDATION 4: TOTAL STORE SIZE
    # -----------------------------------------------------

    # Ensure the total store size within each province-FSA
    # is positive and not NULL.

    if spark.sql("""
        SELECT province_id, fsa
        FROM geo_store_mapping

        GROUP BY province_id, fsa

        HAVING SUM(store_size) <= 0
            OR SUM(store_size) IS NULL
    """).take(1):
        raise ValueError(
            "Province-FSA has invalid total store size"
        )


    # -----------------------------------------------------
    # STORE POPULATION ALLOCATION
    # -----------------------------------------------------

    # Calculate the total store size within each province-FSA.
    #
    # Allocate FSA population to individual stores based
    # on their proportion of the total store size.
    #
    # Retain banner as a descriptive store attribute.

    result = spark.sql(f"""
        WITH store_data AS (
            SELECT
                store_id,
                city_name,
                province_id,
                province_name,
                fsa,
                banner,
                store_size,

                SUM(store_size) OVER (
                    PARTITION BY province_id, fsa
                ) AS total_fsa_store_size

            FROM geo_store_mapping
        )

        SELECT
            s.store_id,
            s.city_name,
            s.province_id,
            s.province_name,
            s.fsa,
            s.banner,

            f.fsa_population * s.store_size
                / s.total_fsa_store_size
                AS store_population

        FROM store_data s

        INNER JOIN {catalog}.silver.fsa_population f
            ON s.province_id = f.province_id
            AND s.fsa = UPPER(TRIM(f.fsa_code))
    """)


    # -----------------------------------------------------
    # SAVE SILVER DELTA TABLE
    # -----------------------------------------------------

    # Replace the previous store population allocation
    # with the latest calculated population.
    #
    # overwriteSchema allows the new banner column
    # to be included in the existing Delta table.

    (
        result.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(
            f"{catalog}.silver.store_population_allocation"
        )
    )


    # -----------------------------------------------------
    # SUCCESS LOGGING AND AUDITING
    # -----------------------------------------------------

    row_count = result.count()

    logger.info(
        "Store population calculated: %s rows",
        row_count
    )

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