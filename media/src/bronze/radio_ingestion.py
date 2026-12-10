"""Read and validate the original Radio Bronze CSV."""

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
    """Read Radio CSV data with its original string columns."""
    records = (
        spark.read.option("header", True)
        .option("inferSchema", False)
        .option("encoding", encoding)
        .option("escape", '"')
        .option("mode", "FAILFAST")
        .csv(source_path)
    )

    if tuple(records.columns) != RADIO_COLUMNS:
        raise ValueError(
            f"Unexpected Radio CSV header at {source_path}. "
            f"Expected {list(RADIO_COLUMNS)}, found {records.columns}."
        )

    return records


def main() -> None:
    """Run Radio Bronze as a Python script task."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source_path", help="Local CSV or Unity Catalog volume path.")
    parser.add_argument("--encoding", default=DEFAULT_ENCODING)
    parser.add_argument("--audit-table", help="Optional fully qualified audit table.")
    args = parser.parse_args()

    logger = get_logger(PIPELINE, LAYER, TASK)
    spark = SparkSession.builder.appName("Media Bronze - Radio").getOrCreate()

    try:
        logger.info("Starting Radio Bronze ingestion")
        records = read_radio_csv(spark, args.source_path, encoding=args.encoding)
        row_count = records.count()
        message = f"Radio Bronze CSV validated: {row_count:,} rows"
        logger.info("%s", message)
        records.printSchema()

        if args.audit_table:
            write_audit(
                spark, args.audit_table, PIPELINE, LAYER, TASK,
                "SUCCESS", row_count, message,
            )

    except Exception as error:
        logger.exception("Radio Bronze ingestion failed")
        if args.audit_table:
            try:
                write_audit(
                    spark, args.audit_table, PIPELINE, LAYER, TASK,
                    "FAILED", 0, str(error),
                )
            except Exception:
                logger.exception("Could not write the Radio Bronze failure audit")
        raise

    finally:
        spark.stop()


if __name__ == "__main__":
    main()