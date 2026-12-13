# Databricks notebook source

"""
PURPOSE:
    Clean Geography reference data from the Bronze Volume
    and save it as Silver Delta tables.

CLEANING OPERATIONS:
    1. Remove leading and trailing spaces from column names.
    2. Remove leading and trailing spaces from column values.
    3. Standardize FSA codes to uppercase.
    4. Convert required numeric columns from STRING to DOUBLE.
    5. Save cleaned data as Silver Delta tables.
    6. Maintain execution logs and audit records.

INPUT FILES:
    bronze.raw_data/PROVINCE.csv
    bronze.raw_data/CITY.csv
    bronze.raw_data/FSA.csv
    bronze.raw_data/STORE MASTER.csv

OUTPUT TABLES:
    silver.province_clean
    silver.city_clean
    silver.city_fsa_clean
    silver.store_master_clean
"""

from pyspark.sql import functions as F
from utils.logger import get_logger
from utils.audit import write_audit


# Retrieve workflow parameters.
dbutils.widgets.text("catalog", "")
dbutils.widgets.text("bronze_volume_path", "")

catalog = dbutils.widgets.get("catalog")
bronze_volume_path = dbutils.widgets.get("bronze_volume_path")

logger = get_logger("geography", "silver", "reference_data_cleaning")


# ---------------------------------------------------------
# CLEAN SOURCE DATA
# ---------------------------------------------------------

def clean_source(name, file_name, numeric_columns, fsa_column=None):
    """Clean a Bronze CSV file and save it as a Silver Delta table."""

    # Prepare the physically ingested Bronze CSV path.
    bronze_file_path = (
        f"{bronze_volume_path.rstrip('/')}/{file_name}"
    )

    # Read the original CSV from the Bronze Unity Catalog Volume.
    df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "false")
        .csv(bronze_file_path)
    )

    # 1. Remove leading and trailing spaces from column names.
    # Example: " province_id " becomes "province_id".
    df = df.toDF(*[column.strip() for column in df.columns])

    # 2. Remove leading and trailing spaces from column values.
    # Example: " Ontario " becomes "Ontario".
    df = df.select(
        *[F.trim(F.col(column)).alias(column) for column in df.columns]
    )

    # 3. Standardize FSA codes to uppercase.
    # Applicable to fsa_code in City-FSA and fsa in Store Master.
    # Example: "m5v" becomes "M5V".
    if fsa_column:
        df = df.withColumn(fsa_column, F.upper(fsa_column))

    # 4. Convert population_count, occupied_dwellings and store_size
    # from STRING to DOUBLE for downstream calculations.
    for column in numeric_columns:
        df = df.withColumn(column, F.col(column).cast("double"))

    # 5. Save the cleaned data as a Silver Delta table.
    # Overwrite replaces the previous cleaned data and schema
    # whenever the Geography pipeline processes a source change.
    # The original Bronze CSV files remain unchanged.
    target = f"{catalog}.silver.{name}_clean"

    (
        df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(target)
    )

    logger.info("Cleaned data saved to %s", target)


# ---------------------------------------------------------
# EXECUTE CLEANING FOR ALL FOUR SOURCE FILES
# ---------------------------------------------------------

try:
    logger.info("Reference data cleaning started")

    # Validate required workflow parameters.
    if not catalog or not bronze_volume_path:
        raise ValueError("Catalog and Bronze Volume path are required")

    # Province:
    # Convert population_count to DOUBLE.
    clean_source(
        "province",
        "PROVINCE.csv",
        ["population_count"]
    )

    # City:
    # Convert occupied_dwellings to DOUBLE.
    clean_source(
        "city",
        "CITY.csv",
        ["occupied_dwellings"]
    )

    # City-FSA:
    # Convert occupied_dwellings to DOUBLE and fsa_code to uppercase.
    clean_source(
        "city_fsa",
        "FSA.csv",
        ["occupied_dwellings"],
        "fsa_code"
    )

    # Store Master:
    # Convert store_size to DOUBLE and fsa to uppercase.
    clean_source(
        "store_master",
        "STORE MASTER.csv",
        ["store_size"],
        "fsa"
    )


    # -----------------------------------------------------
    # SUCCESS LOGGING AND AUDITING
    # -----------------------------------------------------

    # Record successful completion in the pipeline audit table.
    write_audit(
        spark,
        f"{catalog}.control.pipeline_audit",
        "geography",
        "silver",
        "reference_data_cleaning",
        "SUCCESS"
    )

    logger.info("Reference data cleaning completed")


# ---------------------------------------------------------
# FAILURE LOGGING AND AUDITING
# ---------------------------------------------------------

except Exception as error:

    # Log the exception and its traceback.
    logger.exception("Reference data cleaning failed")

    # Record the failure status and error message in the audit table.
    try:
        write_audit(
            spark,
            f"{catalog}.control.pipeline_audit",
            "geography",
            "silver",
            "reference_data_cleaning",
            "FAILED",
            0,
            str(error)
        )

    except Exception:
        # Prevent an audit failure from hiding the original error.
        logger.exception("Audit write failed")

    # Propagate the original exception to the Databricks workflow.
    raise