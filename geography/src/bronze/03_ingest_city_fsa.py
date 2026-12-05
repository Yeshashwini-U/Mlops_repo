
# Databricks notebook source

"""Ingest City-FSA mapping and dwelling data into Bronze."""

from utils.logger import get_logger
from utils.audit import write_audit

dbutils.widgets.text("catalog", "")
dbutils.widgets.text("city_fsa_path", "")

catalog = dbutils.widgets.get("catalog")
source_path = dbutils.widgets.get("city_fsa_path")

logger = get_logger("geography", "bronze", "ingest_city_fsa")
row_count = 0

try:
    logger.info("City-FSA ingestion started")

    if not catalog or not source_path:
        raise ValueError("Catalog or City-FSA path is missing")

    target_table = f"{catalog}.bronze.city_fsa"

    # Read the complete City-FSA source snapshot.
    df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "false")
        .csv(source_path)
    )

    required = {"city_id", "fsa_code", "occupied_dwellings"}
    missing = required - set(df.columns)

    if missing:
        raise ValueError(f"Missing columns: {sorted(missing)}")

    row_count = df.count()

    if row_count == 0:
        raise ValueError("City-FSA source is empty")

    logger.info("Source records: %s", row_count)

    # Overwrite only the City-FSA Bronze table.
    (
        df.write
        .format("delta")
        .mode("overwrite")
        .saveAsTable(target_table)
    )

    logger.info("City-FSA ingestion completed")

    write_audit(
        spark, f"{catalog}.control.pipeline_audit",
        "geography", "bronze", "ingest_city_fsa",
        "SUCCESS", row_count
    )

except Exception as error:
    logger.exception("City-FSA ingestion failed")

    if catalog:
        try:
            write_audit(
                spark, f"{catalog}.control.pipeline_audit",
                "geography", "bronze", "ingest_city_fsa",
                "FAILED", row_count, str(error)
            )
        except Exception:
            logger.exception("Audit write failed")

    raise
