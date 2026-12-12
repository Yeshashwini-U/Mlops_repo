"""Read the original Radio CSV for the Media Bronze task in Databricks.

Purpose
    Check that the raw Radio file has the expected columns before Silver
    processing.

Input
    A headered Radio CSV in a Unity Catalog volume. The Databricks job
    supplies the file path and can override the default Windows-1252 encoding.

Output
    A PySpark DataFrame with the original column names and string columns.
    The task logs the row count and can record the outcome in a Delta audit table.

Operations
    1. Read the existing CSV from the configured path.
    2. Check that the column names and order match the Radio format.
    3. Count the rows, log the result, and write an audit entry if configured.
"""

import argparse

from pyspark.sql import DataFrame, SparkSession

from utils.audit import write_audit
from utils.logger import get_logger


RADIO_COLUMNS = (
    "radio_record_id_PK_SK",
    "campaign_id_NK",
    "campaign_name",
    "broadcast_date",
    "province_name",
    "radio_station",
    "ad_duration_seconds",
    "spots_aired",
    "gross_media_cost",
    "net_media_cost",
    "retail_banner",
    "currency_code",
)

DEFAULT_ENCODING = "windows-1252"
PIPELINE = "media"
LAYER = "bronze"
TASK = "ingest_radio"


def read_radio_csv(
    spark: SparkSession,
    source_path: str,
    *,
    encoding: str = DEFAULT_ENCODING,
) -> DataFrame:
    """Read the raw CSV and verify its header."""
    # Read the source columns as strings for Silver processing.
    records = (
        spark.read
        .option("header", True)
        .option("inferSchema", False)
        .option("encoding", encoding)
        .option("escape", '"')
        .option("mode", "FAILFAST")
        .csv(source_path)
    )

    # Check both the names and order of the source columns.
    if tuple(records.columns) != RADIO_COLUMNS:
        raise ValueError(
            f"Unexpected Radio CSV header at {source_path}. "
            f"Expected {list(RADIO_COLUMNS)}, found {records.columns}."
        )

    return records


def run_radio_bronze(
    spark: SparkSession,
    source_path: str,
    *,
    encoding: str = DEFAULT_ENCODING,
    audit_table: str | None = None,
) -> DataFrame:
    """Read the Radio CSV, count its rows, and record the outcome."""
    logger = get_logger(PIPELINE, LAYER, TASK)
    logger.info("Starting Radio Bronze ingestion")

    try:
        records = read_radio_csv(spark, source_path, encoding=encoding)
        row_count = records.count()
        message = (
            f"Radio Bronze header matched expected columns. Row count: {row_count:,}"
        )
        logger.info("%s", message)

        if audit_table:
            write_audit(
                spark, audit_table, PIPELINE, LAYER, TASK,
                "SUCCESS", row_count, message,
            )

    except Exception as error:
        logger.exception("Radio Bronze ingestion failed")

        if audit_table:
            # Preserve the original task error if the failure audit also fails.
            try:
                write_audit(
                    spark, audit_table, PIPELINE, LAYER, TASK,
                    "FAILED", 0, str(error),
                )
            except Exception:
                logger.exception("Could not write the Radio Bronze failure audit")

        raise

    return records


def main() -> None:
    """Run Radio Bronze with the parameters supplied by the Databricks job."""
    parser = argparse.ArgumentParser(description="Read the Radio Bronze CSV.")
    parser.add_argument(
        "source_path",
        help="Path to the original Radio CSV in the Unity Catalog volume.",
    )
    parser.add_argument(
        "--encoding",
        default=DEFAULT_ENCODING,
        help="Source CSV character encoding.",
    )
    parser.add_argument(
        "--audit-table",
        help="Optional audit table name, such as catalog.control.pipeline_audit.",
    )
    args = parser.parse_args()

    spark = SparkSession.builder.appName("Media Bronze - Radio").getOrCreate()
    try:
        records = run_radio_bronze(
            spark,
            args.source_path,
            encoding=args.encoding,
            audit_table=args.audit_table,
        )
        records.printSchema()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()