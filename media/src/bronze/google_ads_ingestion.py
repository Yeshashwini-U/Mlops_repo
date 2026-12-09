"""Read and validate the original Google Ads Bronze CSV."""

import argparse

from pyspark.sql import DataFrame, SparkSession

from utils.audit import write_audit
from utils.logger import get_logger


GOOGLE_ADS_COLUMNS = (
    "google_ads_record_id_PK_SK",
    "campaign_id_NK",
    "campaign_name",
    "report_date",
    "province_name",
    "amount_spent",
    "currency_code",
    "retail_banner",
)

DEFAULT_ENCODING = "windows-1252"
PIPELINE = "media"
LAYER = "bronze"
TASK = "ingest_google_ads"


def read_google_ads_csv(
    spark: SparkSession,
    source_path: str,
    *,
    encoding: str = DEFAULT_ENCODING,
) -> DataFrame:
    """Read a Google Ads CSV from a local path or Unity Catalog volume."""
    records = (
        spark.read.option("header", True)
        .option("inferSchema", False)
        .option("encoding", encoding)
        .option("escape", '"')
        .option("mode", "FAILFAST")
        .csv(source_path)
    )

    if tuple(records.columns) != GOOGLE_ADS_COLUMNS:
        raise ValueError(
            f"Unexpected Google Ads CSV header at {source_path}. "
            f"Expected {list(GOOGLE_ADS_COLUMNS)}, found {records.columns}."
        )

    return records


def run_google_ads_bronze(
    spark: SparkSession,
    source_path: str,
    *,
    encoding: str = DEFAULT_ENCODING,
    audit_table: str | None = None,
) -> DataFrame:
    """Validate the CSV, log its row count, and optionally write an audit."""
    logger = get_logger(PIPELINE, LAYER, TASK)
    logger.info("Starting Google Ads Bronze ingestion")

    try:
        records = read_google_ads_csv(spark, source_path, encoding=encoding)
        row_count = records.count()
    except Exception as error:
        logger.exception("Google Ads Bronze ingestion failed")
        if audit_table:
            try:
                write_audit(
                    spark, audit_table, PIPELINE, LAYER, TASK,
                    "FAILED", 0, str(error),
                )
            except Exception:
                logger.exception("Could not write the Google Ads Bronze failure audit")
        raise

    message = f"Google Ads Bronze CSV validated: {row_count:,} rows"
    logger.info("%s", message)

    if audit_table:
        write_audit(
            spark, audit_table, PIPELINE, LAYER, TASK,
            "SUCCESS", row_count, message,
        )

    return records


def main() -> None:
    """Run Google Ads Bronze as a Python script task."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source_path", help="Local CSV or Unity Catalog volume path.")
    parser.add_argument("--encoding", default=DEFAULT_ENCODING)
    parser.add_argument("--audit-table", help="Optional fully qualified audit table.")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("Media Bronze - Google Ads").getOrCreate()
    try:
        records = run_google_ads_bronze(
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
    