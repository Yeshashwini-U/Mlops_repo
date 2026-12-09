"""Read and validate the original Flyers Bronze CSV."""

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
    """Read Flyers CSV data with its original string columns."""
    records = (
        spark.read.option("header", True)
        .option("inferSchema", False)
        .option("encoding", encoding)
        .option("escape", '"')
        .option("mode", "FAILFAST")
        .csv(source_path)
    )

    if tuple(records.columns) != FLYERS_COLUMNS:
        raise ValueError(
            f"Unexpected Flyers CSV header at {source_path}. "
            f"Expected {list(FLYERS_COLUMNS)}, found {records.columns}."
        )

    return records


def main() -> None:
    """Run Flyers Bronze as a Python script task."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source_path", help="Local CSV or Unity Catalog volume path.")
    parser.add_argument("--encoding", default=DEFAULT_ENCODING)
    parser.add_argument("--audit-table", help="Optional fully qualified audit table.")
    args = parser.parse_args()

    logger = get_logger(PIPELINE, LAYER, TASK)
    spark = SparkSession.builder.appName("Media Bronze - Flyers").getOrCreate()

    try:
        logger.info("Starting Flyers Bronze ingestion")
        records = read_flyers_csv(spark, args.source_path, encoding=args.encoding)
        row_count = records.count()
        message = f"Flyers Bronze CSV validated: {row_count:,} rows"
        logger.info("%s", message)
        records.printSchema()

        if args.audit_table:
            write_audit(
                spark, args.audit_table, PIPELINE, LAYER, TASK,
                "SUCCESS", row_count, message,
            )

    except Exception as error:
        logger.exception("Flyers Bronze ingestion failed")
        if args.audit_table:
            try:
                write_audit(
                    spark, args.audit_table, PIPELINE, LAYER, TASK,
                    "FAILED", 0, str(error),
                )
            except Exception:
                logger.exception("Could not write the Flyers Bronze failure audit")
        raise

    finally:
        spark.stop()


if __name__ == "__main__":
    main()