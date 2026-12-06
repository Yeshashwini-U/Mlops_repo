"""Read the original Meta Bronze CSV into PySpark."""

import argparse

from pyspark.sql import DataFrame, SparkSession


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


def main() -> None:
    """Run a standalone Bronze smoke check."""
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
    args = parser.parse_args()

    spark = SparkSession.builder.appName("Media Bronze - Meta").getOrCreate()
    try:
        records = read_meta_csv(spark, args.source_path, encoding=args.encoding)
        records.printSchema()
        print(f"Meta Bronze rows: {records.count():,}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()