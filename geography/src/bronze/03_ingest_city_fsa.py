# Databricks notebook source

"""
PURPOSE:
    Physically ingest the original City-FSA CSV from ADLS
    into the Bronze Unity Catalog Managed Volume.

INPUT:
    FSA.csv

OUTPUT:
    bronze.raw_data/FSA.csv

OPERATIONS:
    1. Retrieve workflow parameters.
    2. Remove the previous Bronze CSV if it exists.
    3. Physically copy the original CSV into the Bronze Volume.
    4. Maintain execution logs and audit records.
    5. Handle execution failures.

NOTE:
    The original CSV format and contents are preserved.
    No external table registration, data cleaning,
    transformation or Delta conversion is performed.
"""

from utils.logger import get_logger
from utils.audit import write_audit


# Retrieve workflow parameters from the geography job.
dbutils.widgets.text("catalog", "")
dbutils.widgets.text("city_fsa_path", "")
dbutils.widgets.text("bronze_volume_path", "")

catalog = dbutils.widgets.get("catalog")
source_path = dbutils.widgets.get("city_fsa_path")
bronze_volume_path = dbutils.widgets.get("bronze_volume_path")

logger = get_logger("geography", "bronze", "ingest_city_fsa")

# Keep the last known row count available if the task fails early.
row_count = 0

try:
    logger.info("City-FSA ingestion started")

    # -----------------------------------------------------
    # PREPARE BRONZE STORAGE PATH
    # -----------------------------------------------------

    if not catalog or not source_path or not bronze_volume_path:
        raise ValueError("Required ingestion parameters are missing")

    bronze_file_path = (
        f"{bronze_volume_path.rstrip('/')}/FSA.csv"
    )

    # -----------------------------------------------------
    # PHYSICAL CSV INGESTION
    # -----------------------------------------------------

    # Remove the previous Bronze CSV if it exists.
    for file in dbutils.fs.ls(bronze_volume_path):
        if file.name == "FSA.csv":
            if not dbutils.fs.rm(bronze_file_path):
                raise RuntimeError(
                    "Unable to remove previous City-FSA CSV"
                )

    # Physically copy the original CSV from ADLS
    # into the Bronze Unity Catalog Managed Volume.
    if not dbutils.fs.cp(source_path, bronze_file_path):
        raise RuntimeError("City-FSA CSV ingestion failed")

    # -----------------------------------------------------
    # SUCCESS LOGGING AND AUDITING
    # -----------------------------------------------------

    # Read the ingested CSV only to count records
    # for execution monitoring and auditing.
    df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "false")
        .csv(bronze_file_path)
    )

    row_count = df.count()

    logger.info("City-FSA ingestion completed: %s rows", row_count)

    write_audit(
        spark,
        f"{catalog}.control.pipeline_audit",
        "geography",
        "bronze",
        "ingest_city_fsa",
        "SUCCESS",
        row_count
    )


except Exception as error:

    # -----------------------------------------------------
    # FAILURE LOGGING AND AUDITING
    # -----------------------------------------------------

    logger.exception("City-FSA ingestion failed")

    try:
        write_audit(
            spark,
            f"{catalog}.control.pipeline_audit",
            "geography",
            "bronze",
            "ingest_city_fsa",
            "FAILED",
            row_count,
            str(error)
        )

    except Exception:
        logger.exception("Audit write failed")

    raise