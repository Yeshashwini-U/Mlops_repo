# Databricks notebook source

"""
PURPOSE:
    Register the original Province CSV from ADLS
    as a Bronze Unity Catalog external CSV table.

INPUT:
    PROVINCE.csv

OUTPUT:
    bronze.province
...
"""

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

    df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "false")
        .csv(source_path)
    )

    columns_ddl = ", ".join(
        f"`{name}` STRING" for name in df.columns
    )

    target = f"{catalog}.bronze.province"

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {target} ({columns_ddl})
        USING CSV
        OPTIONS (header 'true')
        LOCATION '{source_path}'
    """)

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