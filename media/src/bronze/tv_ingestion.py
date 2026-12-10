"""Read and validate the original TV Bronze CSV."""

import argparse

from pyspark.sql import DataFrame, SparkSession

from utils.audit import write_audit
from utils.logger import get_logger


TV_COLUMNS = (
    "tv_record_id_PK_SK",
    "campaign_id_NK",
    "campaign_name",
    "broadcast_date",
    "province_name",
    "tv_network",
    "spots_aired",
    "gross_media_cost",
    "net_media_cost",
    "retail_banner",
    "currency_code",
)

DEFAULT_ENCODING = "windows-1252"
PIPELINE = "media"
LAYER = "bronze"
TASK = "ingest_tv"


def read_tv_csv(
    spark: SparkSession,
    source_path: str,
    *,
    encoding: str = DEFAULT_ENCODING,
) -> DataFrame:
    """Read a TV CSV from a local path or Unity Catalog volume."""
    records = (
        spark.read.option("header", True)
        .option("inferSchema", False)
        .option("encoding", encoding)
        .option("escape", '"')
        .option("mode", "FAILFAST")
        .csv(source_path)
    )

    if tuple(records.columns) != TV_COLUMNS:
        raise ValueError(
            f"Unexpected TV CSV header at {source_path}. "
            f"Expected {list(TV_COLUMNS)}, found {records.columns}."
        )

    return records


def main() -> None:
    """Run TV Bronze as a Python script task."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source_path", help="Local CSV or Unity Catalog volume path.")
    parser.add_argument("--encoding", default=DEFAULT_ENCODING)
    parser.add_argument("--audit-table", help="Optional fully qualified audit table.")
    args = parser.parse_args()

    logger = get_logger(PIPELINE, LAYER, TASK)
    spark = SparkSession.builder.appName("Media Bronze - TV").getOrCreate()

    try:
        logger.info("Starting TV Bronze ingestion")
        records = read_tv_csv(spark, args.source_path, encoding=args.encoding)
        row_count = records.count()
        message = f"TV Bronze CSV validated: {row_count:,} rows"
        logger.info("%s", message)
        records.printSchema()

        if args.audit_table:
            write_audit(
                spark, args.audit_table, PIPELINE, LAYER, TASK,
                "SUCCESS", row_count, message,
            )

    except Exception as error:
        logger.exception("TV Bronze ingestion failed")
        if args.audit_table:
            try:
                write_audit(
                    spark, args.audit_table, PIPELINE, LAYER, TASK,
                    "FAILED", 0, str(error),
                )
            except Exception:
                logger.exception("Could not write the TV Bronze failure audit")
        raise

    finally:
        spark.stop()


if __name__ == "__main__":
    main()