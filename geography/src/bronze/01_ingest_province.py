
# Databricks notebook source

"""Ingest the latest Province CSV snapshot into Bronze."""

from utils.logger import get_logger
from utils.audit import write_audit

dbutils.widgets.text("catalog", "")
dbutils.widgets.text("province_path", "")

catalog = dbutils.widgets.get("catalog")
source_path = dbutils.widgets.get("province_path")

logger = get_logger("geography", "bronze", "ingest_province")
row_count = 0

try:
    logger.info("Province ingestion started")

    if not catalog or not source_path:
        raise ValueError("Catalog or Province path is missing")

    target_table = f"{catalog}.bronze.province"

    # Read original CSV values without inferring data types.
    df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "false")
        .csv(source_path)
    )

    # Verify the columns needed for downstream processing.
    required = {"province_id", "province_name", "population_count"}
    missing = required - set(df.columns)

    if missing:
        raise ValueError(f"Missing columns: {sorted(missing)}")

    row_count = df.count()

    if row_count == 0:
        raise ValueError("Province source is empty")

    logger.info("Source records: %s", row_count)

    # Replace only the Province Bronze table.
    (
        df.write
        .format("delta")
        .mode("overwrite")
        .saveAsTable(target_table)
    )

    logger.info("Province ingestion completed")

    write_audit(
        spark, f"{catalog}.control.pipeline_audit",
        "geography", "bronze", "ingest_province",
        "SUCCESS", row_count
    )

except Exception as error:
    logger.exception("Province ingestion failed")

    if catalog:
        try:
            write_audit(
                spark, f"{catalog}.control.pipeline_audit",
                "geography", "bronze", "ingest_province",
                "FAILED", row_count, str(error)
            )
        except Exception:
            logger.exception("Audit write failed")

    raise
