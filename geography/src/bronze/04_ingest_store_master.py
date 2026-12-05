
# Databricks notebook source

"""Ingest the latest Store Master snapshot into Bronze."""

from utils.logger import get_logger
from utils.audit import write_audit

dbutils.widgets.text("catalog", "")
dbutils.widgets.text("store_master_path", "")

catalog = dbutils.widgets.get("catalog")
source_path = dbutils.widgets.get("store_master_path")

logger = get_logger("geography", "bronze", "ingest_store_master")
row_count = 0

try:
    logger.info("Store Master ingestion started")

    if not catalog or not source_path:
        raise ValueError("Catalog or Store Master path is missing")

    target_table = f"{catalog}.bronze.store_master"

    # Retain all original store attributes.
    df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "false")
        .csv(source_path)
    )

    required = {"store_id", "city", "fsa", "store_size"}
    missing = required - set(df.columns)

    if missing:
        raise ValueError(f"Missing columns: {sorted(missing)}")

    row_count = df.count()

    if row_count == 0:
        raise ValueError("Store Master source is empty")

    logger.info("Source records: %s", row_count)

    # Replace the latest Store Master Bronze snapshot.
    (
        df.write
        .format("delta")
        .mode("overwrite")
        .saveAsTable(target_table)
    )

    logger.info("Store Master ingestion completed")

    write_audit(
        spark, f"{catalog}.control.pipeline_audit",
        "geography", "bronze", "ingest_store_master",
        "SUCCESS", row_count
    )

except Exception as error:
    logger.exception("Store Master ingestion failed")

    if catalog:
        try:
            write_audit(
                spark, f"{catalog}.control.pipeline_audit",
                "geography", "bronze", "ingest_store_master",
                "FAILED", row_count, str(error)
            )
        except Exception:
            logger.exception("Audit write failed")

    raise
