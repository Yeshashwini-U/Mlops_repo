
# Databricks notebook source

"""
PURPOSE:
Validate the final Gold output of the Geography Pipeline.

This file verifies that:
1. The final Gold table exists.
2. It contains exactly the five required columns.
3. No required values are null or blank.
4. Every Store ID is unique.
5. Store weights are valid percentages.
6. Weights total 100% within each province.
7. The table is stored in Delta format on ADLS Gen2.

This validation is performed after Gold publication
and before the Media Pipeline consumes the output.

Any failed check raises an error and fails the task.
"""

from pyspark.sql import functions as F

# Receive configuration from the Databricks workflow.
dbutils.widgets.text("catalog", "")
dbutils.widgets.text("gold_adls_path", "")

catalog = dbutils.widgets.get("catalog")
expected_path = dbutils.widgets.get("gold_adls_path")

if not catalog:
    raise ValueError("Unity Catalog name is required")

table_name = f"{catalog}.gold.store_weights"

expected_columns = [
    "store_id",
    "city_name",
    "province_name",
    "fsa",
    "store_weight"
]

print(f"Starting Gold validation: {table_name}")


# VALIDATION 1: Check that the Gold table exists.
# Purpose: Prevent Media from reading a missing dataset.
if not spark.catalog.tableExists(table_name):
    raise ValueError(f"Gold table not found: {table_name}")

df = spark.table(table_name)


# VALIDATION 2: Verify the exact five-column schema.
# Purpose: Ensure the output matches Media's input contract.
if df.columns != expected_columns:
    raise ValueError(
        f"Unexpected Gold schema: {df.columns}"
    )


# VALIDATION 3: Ensure the table is not empty.
# Purpose: Prevent an empty Gold output from reaching Media.
row_count = df.count()

if row_count == 0:
    raise ValueError("Gold table contains no stores")


# VALIDATION 4: Check required values.
# Purpose: Store, city, province, FSA, and weight must be present.
for column in expected_columns:
    invalid = F.col(column).isNull()

    if column != "store_weight":
        invalid = invalid | (
            F.trim(F.col(column).cast("string")) == ""
        )

    if df.filter(invalid).limit(1).count():
        raise ValueError(
            f"Null or blank values found in {column}"
        )


# VALIDATION 5: Check duplicate Store IDs.
# Purpose: Each store must receive exactly one weight.
duplicates = (
    df.groupBy("store_id")
    .count()
    .filter(F.col("count") > 1)
)

if duplicates.limit(1).count():
    raise ValueError("Duplicate Store IDs found")


# VALIDATION 6: Check individual store weights.
# Purpose: A store's allocation percentage must be valid.
invalid_weights = df.filter(
    F.isnan(F.col("store_weight").cast("double"))
    | (F.col("store_weight") < 0)
    | (F.col("store_weight") > 100)
)

if invalid_weights.limit(1).count():
    raise ValueError("Invalid store weights found")


# VALIDATION 7: Check total weight within each province.
# Purpose: Provincial Media spend must be fully allocated.
# A small tolerance handles floating-point differences.
province_totals = (
    df.groupBy("province_name")
    .agg(
        F.sum("store_weight").alias("total_weight")
    )
)

invalid_provinces = province_totals.filter(
    F.abs(F.col("total_weight") - 100.0) > 0.0001
)

if invalid_provinces.limit(1).count():
    raise ValueError(
        "Store weights do not total 100% per province"
    )


# VALIDATION 8: Check Delta storage and ADLS location.
# Purpose: Confirm Media will read the expected Delta dataset.
details = spark.sql(
    f"DESCRIBE DETAIL {table_name}"
).first()

if details["format"].lower() != "delta":
    raise ValueError("Gold table is not in Delta format")

actual_path = details["location"]

if not actual_path.lower().startswith("abfss://"):
    raise ValueError("Gold table is not stored in ADLS Gen2")

# If a specific external path is configured, verify it.
if expected_path:
    if actual_path.rstrip("/") != expected_path.rstrip("/"):
        raise ValueError(
            f"Unexpected Gold location: {actual_path}"
        )


# All checks passed.
print("Geography Gold validation PASSED")
print(f"Total stores: {row_count}")
print(f"Total provinces: {province_totals.count()}")
print(f"Delta location: {actual_path}")
