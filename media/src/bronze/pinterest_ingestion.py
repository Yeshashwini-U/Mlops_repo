"""Read and validate the original Pinterest Bronze CSV."""

import argparse

from pyspark.sql import DataFrame, SparkSession

from utils.audit import write_audit
from utils.logger import get_logger


PINTEREST_COLUMNS = (
    "pinterest_record_id_PK_SK",
    "pin_campaign_id",
    "pin_campaign_name",
    "spend_date",
    "province_name",
    "pinterest_spend",
    "retail_banner",
    "currency_code",
)

DEFAULT_ENCODING = "windows-1252"
PIPELINE = "media"
LAYER = "bronze"
TASK = "ingest_pinterest"


def read_pinterest_csv(
    spark: SparkSession,
    source_path: str,
    *,
    encoding: str = DEFAULT_ENCODING,
) -> DataFrame:
    """Read Pinterest's CSV from a local path or a Unity Catalog volume."""
    records = (
        spark.read.option("header", True)
        .option("inferSchema", False)
        .option("encoding", encoding)
        .option("escape", '"')
        .option("mode", "FAILFAST")
        .csv(source_path)
    )

    if tuple(records.columns) != PINTEREST_COLUMNS:
        raise ValueError(
            f"Unexpected Pinterest CSV header at {source_path}. "
            f"Expected {list(PINTEREST_COLUMNS)}, found {records.columns}."
        )

    return records


def run_pinterest_bronze(
    spark: SparkSession,
    source_path: str,
    *,
    encoding: str = DEFAULT_ENCODING,
    audit_table: str | None = None,
) -> DataFrame:
    """Run the Bronze read, log its result, and optionally audit it."""
    logger = get_logger(PIPELINE, LAYER, TASK)
    logger.info("Starting Pinterest Bronze ingestion")

    try:
        records = read_pinterest_csv(spark, source_path, encoding=encoding)
        row_count = records.count()
    except Exception as error:
        logger.exception("Pinterest Bronze ingestion failed")
        if audit_table:
            try:
                write_audit(
                    spark, audit_table, PIPELINE, LAYER, TASK,
                    "FAILED", 0, str(error),
                )
            except Exception:
                logger.exception("Could not write the Pinterest Bronze failure audit")
        raise

    message = f"Pinterest Bronze CSV validated: {row_count:,} rows"
    logger.info("%s", message)

    if audit_table:
        try:
            write_audit(
                spark, audit_table, PIPELINE, LAYER, TASK,
                "SUCCESS", row_count, message,
            )
        except Exception:
            logger.exception("Could not write the Pinterest Bronze success audit")
            raise

    return records


def main() -> None:
    """Run the Pinterest Bronze task from the command line."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source_path", help="Local CSV or Unity Catalog volume path.")
    parser.add_argument("--encoding", default=DEFAULT_ENCODING)
    parser.add_argument("--audit-table", help="Optional fully qualified audit table.")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("Media Bronze - Pinterest").getOrCreate()
    try:
        records = run_pinterest_bronze(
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