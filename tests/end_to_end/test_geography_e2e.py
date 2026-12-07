# Databricks notebook source

"""
End-to-End data validation for the Geography pipeline.

TESTS PERFORMED:

1. Verify that the final CSV is available and readable.
2. Verify that the source and final output store counts match.
3. Verify that the source and final output contain the same store IDs.

EXECUTION:
    Run after Gold validation.
    Any failed validation stops the workflow.
    This notebook does not modify any data.
"""

# Receive configuration from the Databricks workflow.
dbutils.widgets.text("catalog", "")
dbutils.widgets.text("gold_adls_path", "")

catalog = dbutils.widgets.get("catalog")
gold_path = dbutils.widgets.get("gold_adls_path")

if not catalog or not gold_path:
    raise ValueError("Catalog and Gold ADLS path are required")


# TEST 1: Verify that the final CSV is available and readable.
# Spark raises an error if the CSV is missing or inaccessible.
gold = (
    spark.read
    .option("header", True)
    .option("mode", "FAILFAST")
    .csv(gold_path)
)

# Read the original Store Master from Bronze.
source = spark.table(f"{catalog}.bronze.store_master")


# TEST 2: Verify that no store records are lost during processing.
source_count = source.count()
gold_count = gold.count()

if source_count != gold_count:
    raise ValueError(
        f"Store count mismatch: Source={source_count}, Gold={gold_count}"
    )


# TEST 3: Verify that both datasets contain the same store IDs,
# including their occurrences.
source_ids = source.select("store_id")
gold_ids = gold.select("store_id")

if (
    source_ids.exceptAll(gold_ids).take(1)
    or gold_ids.exceptAll(source_ids).take(1)
):
    raise ValueError("Store IDs differ between source and final output")


# Display results after all tests pass.
print("Geography End-to-End validation PASSED")
print(f"Total stores validated: {gold_count}")
print(f"Validated CSV location: {gold_path}")