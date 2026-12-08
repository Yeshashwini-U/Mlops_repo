# Databricks notebook source

"""
PURPOSE:
    Register the original Province CSV from ADLS
    as a Bronze Unity Catalog external CSV table.

INPUT:
    PROVINCE.csv

OUTPUT:
    bronze.province

OPERATIONS:
    1. Read the original CSV from ADLS.
    2. Register the CSV as an external table.
    3. Maintain execution logs and audit records.
    4. Handle execution failures.

NOTE:
    No data cleaning, validation, standardization or transformation
    is performed in Bronze.
    The original CSV file is not copied, moved or modified.
    All columns are registered as STRING.
"""

from utils.logger import get_logger
from utils.audit import write_audit


# Retrieve the catalog name and Province CSV path from the workflow.
dbutils.widgets.text("catalog", "")
dbutils.widgets.text("province_path", "")

catalog = dbutils.widgets.get("catalog")
source_path = dbutils.widgets.get("province_path")

logger = get_logger("geography", "bronze", "ingest_province")

row_count = 0

try:
    logger.info("Province ingestion started")

    # -----------------------------------------------------
    # READ SOURCE CSV
    # -----------------------------------------------------

    # Read the original Province CSV directly from ADLS.
    # Preserve the original column names and STRING data types.
    df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "false")
        .csv(source_path)
    )

    # -----------------------------------------------------
    # REGISTER BRONZE EXTERNAL TABLE
    # -----------------------------------------------------

    # Prepare the table schema using the original CSV column names.
    # Numeric data type conversion will be performed in Silver.
    columns_ddl = ", ".join(
        f"`{name}` STRING" for name in df.columns
    )

    target = f"{catalog}.bronze.province"

    # Register the original CSV as a Unity Catalog external table.
    # Retain the existing registration if the table already exists.
    # No additional physical copy of the source CSV is created.
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {target} ({columns_ddl})
        USING CSV
        OPTIONS (header 'true')
        LOCATION '{source_path}'
    """)

    # -----------------------------------------------------
    # SUCCESS LOGGING AND AUDITING
    # -----------------------------------------------------

    # Count source records only for execution monitoring and auditing.
    row_count = df.count()

    logger.info("Province ingestion completed: %s rows", row_count)

    # Record successful ingestion in the pipeline audit table.
    write_audit(
        spark,
        f"{catalog}.control.pipeline_audit",
        "geography",
        "bronze",
        "ingest_province",
        "SUCCESS",
        row_count
    )


except Exception as error:

    # -----------------------------------------------------
    # FAILURE LOGGING AND AUDITING
    # -----------------------------------------------------

    # Record the execution error and its traceback.
    logger.exception("Province ingestion failed")

    # Record the failure status and error message in the audit table.
    try:
        write_audit(
            spark,
            f"{catalog}.control.pipeline_audit",
            "geography",
            "bronze",
            "ingest_province",
            "FAILED",
            row_count,
            str(error)
        )

    except Exception:
        # Prevent an audit failure from hiding the original error.
        logger.exception("Audit write failed")

    # Propagate the original exception to mark the workflow task as failed.
    raise