"""
Integration tests for the Geography pipeline.

TESTS PERFORMED:

1. Required Table Validation
   - Verify that all 12 required Bronze, Silver and Gold tables exist.

2. Province-to-City Population Allocation
   - Verify that the total population allocated to cities matches
     the original population of each province.
   - Allow a floating-point tolerance of 0.01.

3. City-to-FSA Population Allocation
   - Verify that the total population allocated to FSAs matches
     the total population allocated to cities.
   - Allow a floating-point difference of less than 0.01.

4. Store Population Allocation
   - Verify that the source and allocated store counts match.
   - Check for duplicate and null store IDs.
   - Ensure every source store receives a population allocation.
   - Check for null, NaN and negative store population values.

5. Silver-to-Gold Store Consistency
   - Verify that Silver and Gold store counts match.
   - Ensure every store in Silver is present in the Gold
     province_store_weight table.

EXECUTION:
   - Run separately after the Geography pipeline execution.
   - These tests only read data and do not modify any tables.
   - These tests do not trigger the Databricks workflow.
   - Final published CSV validation is handled separately.
"""
"""
Integration tests for the Geography pipeline.

Validate table availability, population allocation and store
consistency across Bronze, Silver and Gold layers.

These tests only read data and do not trigger the workflow.
"""

import os

import pytest
from databricks.connect import DatabricksSession


@pytest.fixture(scope="module")
def spark():
    # Reuse the same Databricks Spark session for all tests.
    return DatabricksSession.builder.getOrCreate()


@pytest.fixture(scope="module")
def catalog():
    # Retrieve the catalog name from the test environment.
    catalog_name = os.environ.get("MMM_CATALOG")

    if not catalog_name:
        raise ValueError("MMM_CATALOG is not configured")

    if not catalog_name.replace("_", "").isalnum():
        raise ValueError("Invalid catalog name")

    return catalog_name


def test_required_tables_exist(spark, catalog):
    # Verify that all required Bronze, Silver and Gold tables exist.
    tables = [
        "bronze.province",
        "bronze.city",
        "bronze.city_fsa",
        "bronze.store_master",
        "silver.province_clean",
        "silver.city_clean",
        "silver.city_fsa_clean",
        "silver.store_master_clean",
        "silver.city_population",
        "silver.fsa_population",
        "silver.store_population_allocation",
        "gold.province_store_weight"
    ]

    for table in tables:
        assert spark.catalog.tableExists(f"{catalog}.{table}"), (
            f"Required table is missing: {catalog}.{table}"
        )


def test_province_to_city_allocation(spark, catalog):
    # Compare the original population of each province with
    # the total population allocated to its cities.
    invalid = spark.sql(f"""
        WITH allocated AS (
            SELECT
                province_id,
                SUM(city_population) AS allocated_population
            FROM `{catalog}`.silver.city_population
            GROUP BY province_id
        )

        SELECT p.province_id
        FROM `{catalog}`.silver.province_clean p
        LEFT JOIN allocated a
            ON p.province_id = a.province_id
        WHERE a.allocated_population IS NULL
           OR ABS(
                p.population_count - a.allocated_population
           ) > 0.01
    """)

    # No province should lose or gain population during allocation.
    assert not invalid.take(1), (
        "Province-to-City population allocation mismatch"
    )


def test_city_to_fsa_allocation(spark, catalog):
    # Calculate the total population before and after FSA allocation.
    totals = spark.sql(f"""
        SELECT
            (
                SELECT SUM(city_population)
                FROM `{catalog}`.silver.city_population
            ) AS city_total,
            (
                SELECT SUM(fsa_population)
                FROM `{catalog}`.silver.fsa_population
            ) AS fsa_total
    """).first()

    assert totals.city_total is not None, "City population is missing"
    assert totals.fsa_total is not None, "FSA population is missing"

    # Population totals must match within the allowed tolerance.
    assert abs(totals.city_total - totals.fsa_total) < 0.01, (
        "City-to-FSA population allocation mismatch"
    )


def test_store_allocation(spark, catalog):
    # Check whether every source store receives one population
    # allocation without duplicates or missing stores.
    counts = spark.sql(f"""
        SELECT
            (
                SELECT COUNT(*)
                FROM `{catalog}`.silver.store_master_clean
            ) AS source_count,
            COUNT(*) AS allocated_count,
            COUNT(DISTINCT store_id) AS unique_count
        FROM `{catalog}`.silver.store_population_allocation
    """).first()

    assert counts.source_count == counts.allocated_count, (
        "Store count mismatch after population allocation"
    )

    assert counts.allocated_count == counts.unique_count, (
        "Duplicate or null store IDs detected"
    )

    # Identify stores that are missing from the allocation output.
    missing_stores = spark.sql(f"""
        SELECT s.store_id
        FROM `{catalog}`.silver.store_master_clean s
        LEFT ANTI JOIN
            `{catalog}`.silver.store_population_allocation a
            ON s.store_id = a.store_id
    """)

    assert not missing_stores.take(1), (
        "Some stores are missing from Silver allocation"
    )

    # Store population must not contain null, NaN or negative values.
    invalid = spark.sql(f"""
        SELECT store_id
        FROM `{catalog}`.silver.store_population_allocation
        WHERE store_population IS NULL
           OR ISNAN(store_population)
           OR store_population < 0
    """)

    assert not invalid.take(1), (
        "Invalid store population values detected"
    )


def test_silver_to_gold(spark, catalog):
    # Verify that the store count remains unchanged after
    # calculating province-level store weights.
    counts = spark.sql(f"""
        SELECT
            (
                SELECT COUNT(*)
                FROM `{catalog}`.silver.store_population_allocation
            ) AS silver_count,
            (
                SELECT COUNT(*)
                FROM `{catalog}`.gold.province_store_weight
            ) AS gold_count
    """).first()

    assert counts.silver_count == counts.gold_count, (
        "Store count mismatch between Silver and Gold"
    )

    # Ensure every Silver store is available in the Gold layer.
    missing_stores = spark.sql(f"""
        SELECT s.store_id
        FROM `{catalog}`.silver.store_population_allocation s
        LEFT ANTI JOIN
            `{catalog}`.gold.province_store_weight g
            ON s.store_id = g.store_id
    """)

    assert not missing_stores.take(1), (
        "Some Silver stores are missing from Gold"
    )
