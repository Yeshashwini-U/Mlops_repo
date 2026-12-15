# Databricks notebook source

"""
PURPOSE:
    Physically ingest the original Province CSV from ADLS
    into Bronze ADLS storage and register an External CSV Table.

INPUT:
    PROVINCE.csv

OUTPUT:
    bronze.province_raw

OPERATIONS:
    1. Retrieve workflow parameters.
    2. Remove the previous Bronze CSV if it exists.
    3. Physically copy the original CSV into Bronze ADLS.
    4. Register the External CSV Table.
    5. Maintain execution logs and audit records.
    6. Handle execution failures.

NOTE:
    The original CSV format and contents are preserved.
    No data cleaning, transformation or Delta conversion
    is performed.
"""

from utils.logger import get_logger
from utils.audit import write_audit


# Retrieve workflow parameters from the geography job.
dbutils.widgets.text("catalog", "")
dbutils.widgets.text("province_path", "")
dbutils.widgets.text("bronze_adls_path", "")

catalog = dbutils.widgets.get("catalog")
source_path = dbutils.widgets.get("province_path")
bronze_adls_path = dbutils.widgets.get("bronze_adls_path")

logger = get_logger("geography", "bronze", "ingest_province")

# Keep the last known row count available if the task fails early.
row_count = 0

try:
    logger.info("Province ingestion started")

    # -----------------------------------------------------
    # PREPARE BRONZE STORAGE PATH
    # -----------------------------------------------------

    if not catalog or not source_path or not bronze_adls_path:
        raise ValueError("Required ingestion parameters are missing")

    bronze_directory = (
        f"{bronze_adls_path.rstrip('/')}/province"
    )

    bronze_file_path = (
        f"{bronze_directory}/PROVINCE.csv"
    )

    bronze_table = f"{catalog}.bronze.province_raw"

    dbutils.fs.mkdirs(bronze_directory)

    # -----------------------------------------------------
    # PHYSICAL CSV INGESTION
    # -----------------------------------------------------

    # Remove the previous Bronze CSV if it exists.
    for file in dbutils.fs.ls(bronze_directory):
        if file.name == "PROVINCE.csv":
            if not dbutils.fs.rm(bronze_file_path):
                raise RuntimeError(
                    "Unable to remove previous Province CSV"
                )

    # Physically copy the original CSV into Bronze ADLS.
    if not dbutils.fs.cp(source_path, bronze_file_path):
        raise RuntimeError("Province CSV ingestion failed")

    # -----------------------------------------------------
    # REGISTER EXTERNAL CSV TABLE
    # -----------------------------------------------------

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {bronze_table}
        USING CSV
        OPTIONS (
            header = 'true',
            inferSchema = 'false'
        )
        LOCATION '{bronze_directory}'
    """)

    spark.sql(f"REFRESH TABLE {bronze_table}")

    # -----------------------------------------------------
    # SUCCESS LOGGING AND AUDITING
    # -----------------------------------------------------

    # Read the external CSV table only to count records
    # for execution monitoring and auditing.
    df = spark.table(bronze_table)

    row_count = df.count()

    logger.info("Province ingestion completed: %s rows", row_count)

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

    logger.exception("Province ingestion failed")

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
        logger.exception("Audit write failed")

    raise