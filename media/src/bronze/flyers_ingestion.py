"""Read the original Flyers CSV for the Media Bronze task in Databricks.

Purpose
    Check that the raw Flyers file has the expected columns before Silver processing.

Input
    A headered Flyers CSV in a Unity Catalog volume. The Databricks job supplies
    the file path and can override the default Windows-1252 encoding.

Output
    A PySpark DataFrame with the original column names and string columns.
    The task logs the row count and can record the outcome in a Delta audit table.

Operations
    1. Read the existing CSV from the configured path.
    2. Check that the column names and order match the Flyers format.
    3. Count the rows, log the result, and write an audit entry if configured.
"""

import argparse

from pyspark.sql import DataFrame, SparkSession

from utils.audit import write_audit
from utils.logger import get_logger


FLYERS_COLUMNS = (
    "flyer_record_id_PK_SK",
    "campaign_id_NK",
    "flyer_campaign_name",
    "distribution_date",
    "province_name",
    "retail_banner",
    "distribution_type",
    "copies_distributed",
    "distribution_cost",
    "printing_cost",
    "currency_code",
)

DEFAULT_ENCODING = "windows-1252"
PIPELINE = "media"
LAYER = "bronze"
TASK = "ingest_flyers"


def read_flyers_csv(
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
    if tuple(records.columns) != FLYERS_COLUMNS:
        raise ValueError(
            f"Unexpected Flyers CSV header at {source_path}. "
            f"Expected {list(FLYERS_COLUMNS)}, found {records.columns}."
        )

    return records


def run_flyers_bronze(
    spark: SparkSession,
    source_path: str,
    *,
    encoding: str = DEFAULT_ENCODING,
    audit_table: str | None = None,
) -> DataFrame:
    """Read the Flyers CSV, count its rows, and record the outcome."""
    logger = get_logger(PIPELINE, LAYER, TASK)
    logger.info("Starting Flyers Bronze ingestion")

    try:
        records = read_flyers_csv(spark, source_path, encoding=encoding)
        row_count = records.count()
        message = (
            f"Flyers Bronze header matched expected columns. Row count: {row_count:,}"
        )
        logger.info("%s", message)

        if audit_table:
            write_audit(
                spark, audit_table, PIPELINE, LAYER, TASK,
                "SUCCESS", row_count, message,
            )

    except Exception as error:
        logger.exception("Flyers Bronze ingestion failed")

        if audit_table:
            # Preserve the original task error if the failure audit also fails.
            try:
                write_audit(
                    spark, audit_table, PIPELINE, LAYER, TASK,
                    "FAILED", 0, str(error),
                )
            except Exception:
                logger.exception("Could not write the Flyers Bronze failure audit")

        raise

    return records


def main() -> None:
    """Run Flyers Bronze with the parameters supplied by the Databricks job."""
    parser = argparse.ArgumentParser(description="Read the Flyers Bronze CSV.")
    parser.add_argument(
        "source_path",
        help="Path to the original Flyers CSV in the Unity Catalog volume.",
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

    spark = SparkSession.builder.appName("Media Bronze - Flyers").getOrCreate()
    try:
        records = run_flyers_bronze(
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