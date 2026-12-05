
"""
PURPOSE:
Integration testing for the Sobeys MMM Geography Pipeline.

This file verifies that:
1. All required Bronze, Silver, and Gold Delta tables exist.
2. Province population is correctly allocated to cities.
3. City population is correctly allocated to FSAs.
4. Every store receives a population allocation.
5. Every store from the Silver layer reaches the Gold layer.

These tests check the interaction between pipeline stages.
They do not modify any data.
"""

import os
import pytest

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


@pytest.fixture(scope="module")
def spark():
    # Create or reuse the Spark session for reading Delta tables.
    return SparkSession.builder.getOrCreate()


@pytest.fixture(scope="module")
def catalog():
    # Get the Unity Catalog name for the test environment.
    catalog_name = os.environ.get("MMM_CATALOG")

    if not catalog_name:
        raise ValueError("MMM_CATALOG is not configured")

    return catalog_name


def test_required_tables_exist(spark, catalog):
    """
    PURPOSE:
    Confirm that all expected tables were created by the pipeline.

    If a table is missing, downstream transformations may fail.
    """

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
        "gold.province_store_weight",
        "gold.store_weights"
    ]

    for table in tables:
        full_name = f"{catalog}.{table}"

        assert spark.catalog.tableExists(full_name), (
            f"Required table is missing: {full_name}"
        )


def test_province_to_city_allocation(spark, catalog):
    """
    PURPOSE:
    Check whether the total population allocated to cities
    equals the original population of each province.

    This ensures no population is lost or duplicated
    during the Province-to-City transformation.
    """

    province = spark.table(
        f"{catalog}.silver.province_clean"
    )

    city = spark.table(
        f"{catalog}.silver.city_population"
    )

    # Calculate allocated city population within each province.
    allocated = city.groupBy("province_id").agg(
        F.sum("city_population").alias("allocated_population")
    )

    # Compare the allocated population with source population.
    comparison = province.join(
        allocated, "province_id", "left"
    )

    invalid = comparison.filter(
        F.col("allocated_population").isNull()
        | (
            F.abs(
                F.col("population_count")
                - F.col("allocated_population")
            ) > 0.01
        )
    )

    assert invalid.count() == 0, (
        "Province-to-City population allocation mismatch"
    )


def test_city_to_fsa_allocation(spark, catalog):
    """
    PURPOSE:
    Verify that the total population allocated to FSAs
    equals the total population previously allocated to cities.

    Population should be redistributed, not lost or added.
    """

    city = spark.table(
        f"{catalog}.silver.city_population"
    )

    fsa = spark.table(
        f"{catalog}.silver.fsa_population"
    )

    city_total = city.agg(
        F.sum("city_population")
    ).first()[0]

    fsa_total = fsa.agg(
        F.sum("fsa_population")
    ).first()[0]

    assert city_total is not None
    assert fsa_total is not None

    # Compare totals, allowing a small floating-point difference.
    assert abs(city_total - fsa_total) < 0.01, (
        "City-to-FSA population allocation mismatch"
    )


def test_store_allocation(spark, catalog):
    """
    PURPOSE:
    Ensure every store in Store Master receives exactly
    one population allocation in the Silver layer.

    This helps identify missing store mappings and duplicates.
    """

    stores = spark.table(
        f"{catalog}.silver.store_master_clean"
    )

    allocated = spark.table(
        f"{catalog}.silver.store_population_allocation"
    )

    # The number of stores should remain unchanged.
    assert stores.count() == allocated.count()

    # Every store ID must occur only once.
    assert allocated.select("store_id").distinct().count() == (
        allocated.count()
    )

    # Identify source stores missing from the allocation output.
    missing_stores = stores.select("store_id").join(
        allocated.select("store_id"),
        "store_id",
        "left_anti"
    )

    assert missing_stores.count() == 0, (
        "Some stores are missing from Silver allocation"
    )

    # Store population values must be valid and nonnegative.
    invalid_population = allocated.filter(
        F.col("store_population").isNull()
        | F.isnan("store_population")
        | (F.col("store_population") < 0)
    )

    assert invalid_population.count() == 0, (
        "Invalid store population values detected"
    )


def test_silver_to_gold(spark, catalog):
    """
    PURPOSE:
    Ensure all stores processed in Silver reach the Gold layer.

    This confirms that the final weight calculation has not
    removed any stores.
    """

    silver = spark.table(
        f"{catalog}.silver.store_population_allocation"
    )

    gold = spark.table(
        f"{catalog}.gold.store_weights"
    )

    # The number of stores must remain consistent.
    assert silver.count() == gold.count()

    # Check for stores present in Silver but missing in Gold.
    missing_stores = silver.select("store_id").join(
        gold.select("store_id"),
        "store_id",
        "left_anti"
    )

    assert missing_stores.count() == 0, (
        "Some Silver stores are missing from Gold"
    )
