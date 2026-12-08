"""Read and validate the original Meta Bronze CSV."""

import argparse

from pyspark.sql import DataFrame, SparkSession

from utils.audit import write_audit
from utils.logger import get_logger


META_COLUMNS = (
    "meta_record_id_PK_SK",
    "campaign_id",
    "campaign_name",
    "spend_date",
    "province_name",
    "amount_spent",
    "retail_banner",
    "currency_code",
)

DEFAULT_ENCODING = "windows-1252"
PIPELINE = "media"
LAYER = "bronze"
TASK = "ingest_meta"


def read_meta_csv(
    spark: SparkSession,
    source_path: str,
    *,
    encoding: str = DEFAULT_ENCODING,
) -> DataFrame:
    """Read Meta's CSV from a local path or a Unity Catalog volume path."""
    records = (
        spark.read.option("header", True)
        .option("inferSchema", False)
        .option("encoding", encoding)
        .option("escape", '"')
        .option("mode", "FAILFAST")
        .csv(source_path)
    )

    if tuple(records.columns) != META_COLUMNS:
        raise ValueError(
            f"Unexpected Meta CSV header at {source_path}. "
            f"Expected {list(META_COLUMNS)}, found {records.columns}."
        )

    return records


def run_meta_bronze(
    spark: SparkSession,
    source_path: str,
    *,
    encoding: str = DEFAULT_ENCODING,
    audit_table: str | None = None,
) -> DataFrame:
    """Run the Bronze read, log its result, and optionally audit it."""
    logger = get_logger(PIPELINE, LAYER, TASK)
    logger.info("Starting Meta Bronze ingestion")

    try:
        records = read_meta_csv(spark, source_path, encoding=encoding)
        row_count = records.count()
    except Exception as error:
        logger.exception("Meta Bronze ingestion failed")

        if audit_table:
            try:
                write_audit(
                    spark, audit_table, PIPELINE, LAYER, TASK,
                    "FAILED", 0, str(error),
                )
            except Exception:
                logger.exception("Could not write the Meta Bronze failure audit")

        raise

    message = f"Meta Bronze CSV validated: {row_count:,} rows"
    logger.info("%s", message)

    if audit_table:
        try:
            write_audit(
                spark, audit_table, PIPELINE, LAYER, TASK,
                "SUCCESS", row_count, message,
            )
        except Exception:
            logger.exception("Could not write the Meta Bronze success audit")
            raise

    return records


def main() -> None:
    """Run the Bronze task from the command line."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "source_path",
        help="Path to a local Meta CSV or a Unity Catalog volume file.",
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

    spark = SparkSession.builder.appName("Media Bronze - Meta").getOrCreate()
    try:
        records = run_meta_bronze(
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