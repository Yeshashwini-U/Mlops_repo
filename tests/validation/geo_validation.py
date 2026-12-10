# Databricks notebook source

"""
Validate the final published CSV output of the Geography pipeline.

VALIDATIONS PERFORMED:

1. Verify that the configured ADLS path is valid.
2. Verify that the published CSV is available and readable.
3. Verify that the CSV contains exactly six required columns.
4. Ensure the published dataset is not empty.
5. Check for null or blank values in the original required columns.
6. Ensure every store ID is unique.
7. Verify that store weights are numeric and between 0 and 100.
8. Verify that store weights total 100% within each province.

EXECUTION:
    Run after the final Gold publication task.
    Any failed validation raises an error and fails the task.
    This notebook only reads data and does not modify the output.
"""

# Receive the final CSV location from workflow parameters.
dbutils.widgets.text("gold_adls_path", "")
gold_path = dbutils.widgets.get("gold_adls_path")


# VALIDATION 1: Verify the ADLS output path.
if not gold_path.lower().startswith("abfss://"):
    raise ValueError("A valid ADLS Gen2 output path is required")

print(f"Starting Gold validation: {gold_path}")


# VALIDATION 2: Read the published CSV.
# Spark raises an error if the output is missing or inaccessible.
df = (
    spark.read
    .option("header", True)
    .option("mode", "FAILFAST")
    .csv(gold_path)
)


# VALIDATION 3: Verify the required output columns.
expected_columns = [
    "store_id",
    "city_name",
    "province_name",
    "fsa",
    "banner",
    "store_weight"
]

if df.columns != expected_columns:
    raise ValueError(f"Unexpected Gold columns: {df.columns}")


# Convert store_weight to a numeric type for validation.
# Invalid numeric values are converted to NULL.
df = df.withColumn(
    "store_weight",
    df.store_weight.try_cast("double")
)

df.createOrReplaceTempView("gold_output")


# VALIDATIONS 4, 5, 6 and 7:
# Check row count, missing values, duplicate IDs and invalid weights.
summary = spark.sql("""
    SELECT
        COUNT(*) AS total_stores,
        COUNT(DISTINCT store_id) AS unique_stores,

        COUNT_IF(
            store_id IS NULL OR TRIM(store_id) = ''
            OR city_name IS NULL OR TRIM(city_name) = ''
            OR province_name IS NULL OR TRIM(province_name) = ''
            OR fsa IS NULL OR TRIM(fsa) = ''
            OR store_weight IS NULL
        ) AS missing_values,

        COUNT_IF(
            ISNAN(store_weight)
            OR store_weight < 0
            OR store_weight > 100
        ) AS invalid_weights

    FROM gold_output
""").first()


if summary.total_stores == 0:
    raise ValueError("Gold output contains no stores")

if summary.missing_values > 0:
    raise ValueError("Null, blank or nonnumeric values found")

if summary.total_stores != summary.unique_stores:
    raise ValueError("Duplicate store IDs found")

if summary.invalid_weights > 0:
    raise ValueError("Invalid store weights found")


# VALIDATION 8: Verify that each province's total weight is 100%.
# The tolerance allows minor floating-point differences.
invalid_provinces = spark.sql("""
    SELECT
        province_name,
        SUM(store_weight) AS total_weight
    FROM gold_output
    GROUP BY province_name
    HAVING ABS(SUM(store_weight) - 100.0) > 0.0001
""")

if invalid_provinces.take(1):
    raise ValueError("Store weights do not total 100% per province")


# Display the validation results after all checks pass.
print("Geography Gold validation PASSED")
print(f"Total stores: {summary.total_stores}")
print(f"CSV location: {gold_path}")