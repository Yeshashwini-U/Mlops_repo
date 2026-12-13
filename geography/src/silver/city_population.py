# Databricks notebook source

"""
Allocate province population to individual cities based on
their proportion of occupied dwellings.

Formula:
    City Population = Province Population *
                      (City Dwellings / Total Province Dwellings)

Input Tables:
    silver.province_clean
    silver.city_clean

Output Table:
    silver.city_population
"""

from utils.logger import get_logger
from utils.audit import write_audit

# Retrieve the catalog name passed from the Databricks workflow.
dbutils.widgets.text("catalog", "")
catalog = dbutils.widgets.get("catalog")

# Initialize the logger for monitoring task execution.
logger = get_logger("geography", "silver", "city_population")

try:
    logger.info("City population allocation started")

    # Check whether every city belongs to a valid province.
    # LEFT ANTI JOIN returns cities without a matching province.
    if spark.sql(f"""
        SELECT c.city_id
        FROM {catalog}.silver.city_clean c
        LEFT ANTI JOIN {catalog}.silver.province_clean p
            ON c.province_id = p.province_id
    """).take(1):
        raise ValueError("Cities with unknown province IDs found")

    # Ensure the total occupied dwellings in each province is positive.
    # This prevents division by zero or invalid population allocation.
    if spark.sql(f"""
        SELECT province_id
        FROM {catalog}.silver.city_clean
        GROUP BY province_id
        HAVING SUM(occupied_dwellings) <= 0
    """).take(1):
        raise ValueError("Province has nonpositive total dwellings")

    # Calculate the total occupied dwellings within each province
    # using a window function while retaining individual city records.
    #
    # Join the city records with province population data and allocate
    # population according to each city's share of occupied dwellings.
    #
    # The CTE exists only within this query and does not create
    # an additional table or temporary view.
    result = spark.sql(f"""
        WITH city_data AS (
            SELECT
                *,
                SUM(occupied_dwellings) OVER (
                    PARTITION BY province_id
                ) AS total_dwellings
            FROM {catalog}.silver.city_clean
        )

        SELECT
            c.city_id,
            c.city_name,
            c.province_id,
            p.province_name,
            p.population_count * c.occupied_dwellings
                / c.total_dwellings AS city_population
        FROM city_data c
        INNER JOIN {catalog}.silver.province_clean p
            ON c.province_id = p.province_id
    """)

    # Store the calculated city population as a Silver Delta table.
    # Overwrite the existing data whenever the geography pipeline
    # recalculates population following a source change.
    (
        result.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(f"{catalog}.silver.city_population")
    )

    # Count the number of city records processed for execution tracking.
    row_count = result.count()

    logger.info("City population calculated: %s rows", row_count)

    # Record successful task execution and processed row count
    # in the centralized pipeline audit table.
    write_audit(
        spark, f"{catalog}.control.pipeline_audit",
        "geography", "silver", "city_population",
        "SUCCESS", row_count
    )

except Exception:
    # Log the exception and propagate the error so that Databricks
    # marks the task as failed and prevents downstream processing.
    logger.exception("City population allocation failed")
    raise