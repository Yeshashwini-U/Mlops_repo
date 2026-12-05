
# Databricks notebook source

"""Ingest the latest City CSV snapshot into Bronze."""

from utils.logger import get_logger
from utils.audit import write_audit

dbutils.widgets.text("catalog", "")
dbutils.widgets.text("city_path", "")

catalog = dbutils.widgets.get("catalog")
source_path = dbutils.widgets.get("city_path")

logger = get_logger("geography", "bronze", "ingest_city")
row_count = 0

try:
    logger.info("City ingestion started")

    if not catalog or not source_path:
        raise ValueError("Catalog or City path is missing")

    target_table = f"{catalog}.bronze.city"

    # Preserve the source values in the Bronze layer.
    df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "false")
        .csv(source_path)
    )

    required = {
        "city_id", "city_name",
        "province_id", "occupied_dwellings"
    }
    missing = required - set(df.columns)

    if missing:
        raise ValueError(f"Missing columns: {sorted(missing)}")

    row_count = df.count()

    if row_count == 0:
        raise ValueError("City source is empty")

    logger.info("Source records: %s", row_count)

    # Replace the current City snapshot.
    (
        df.write
        .format("delta")
        .mode("overwrite")
        .saveAsTable(target_table)
    )

    logger.info("City ingestion completed")

    write_audit(
        spark, f"{catalog}.control.pipeline_audit",
        "geography", "bronze", "ingest_city",
        "SUCCESS", row_count
    )

except Exception as error:
    logger.exception("City ingestion failed")

    if catalog:
        try:
            write_audit(
                spark, f"{catalog}.control.pipeline_audit",
                "geography", "bronze", "ingest_city",
                "FAILED", row_count, str(error)
            )
        except Exception:
            logger.exception("Audit write failed")

    raise
