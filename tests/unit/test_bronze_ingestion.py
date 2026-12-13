"""Verify the shared Media Silver CSV reader with local Spark.

Purpose
    Check that Silver reads staged Bronze CSVs without changing source values
    and rejects unexpected headers.

Input
    One temporary Windows-1252 CSV per platform and test case.

Checks
    1. Confirm the source column names and order.
    2. Confirm that Spark reads every column as a string.
    3. Check that accented text, quoted commas, and leading zeros are preserved.
    4. Confirm that an unexpected column name raises a ValueError.
"""

import csv
import tempfile
import unittest
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.types import StringType

from media.src.silver.common.common_cleaning import read_media_csv


# Define fixture headers independently of the Silver platform constants.
CSV_CASES = (
    (
        "Meta",
        "meta_record_id_PK_SK,campaign_id,campaign_name,spend_date,"
        "province_name,amount_spent,retail_banner,currency_code",
        (
            "001", "CMP002", "Weekly, Deals", "2023-07-13",
            "Québec", "001.50", "IGA Extra", "CAD",
        ),
    ),
    (
        "Pinterest",
        "pinterest_record_id_PK_SK,pin_campaign_id,pin_campaign_name,spend_date,"
        "province_name,pinterest_spend,retail_banner,currency_code",
        (
            "001", "CMP002", "Weekly, Deals", "2023-07-13",
            "Québec", "001.50", "IGA Extra", "CAD",
        ),
    ),
    (
        "Google Ads",
        "google_ads_record_id_PK_SK,campaign_id_NK,campaign_name,report_date,"
        "province_name,amount_spent,currency_code,retail_banner",
        (
            "001", "CMP002", "Weekly, Deals", "2023-07-13",
            "Québec", "001.50", "CAD", "IGA Extra",
        ),
    ),
    (
        "Flyers",
        "flyer_record_id_PK_SK,campaign_id_NK,flyer_campaign_name,distribution_date,"
        "province_name,retail_banner,distribution_type,copies_distributed,"
        "distribution_cost,printing_cost,currency_code",
        (
            "001",
            "CMP002",
            "Weekly, Deals",
            "2023-07-13",
            "Québec",
            "IGA Extra",
            "Door-to-Door",
            "00100",
            "001.50",
            "002.50",
            "CAD",
        ),
    ),
    (
        "Radio",
        "radio_record_id_PK_SK,campaign_id_NK,campaign_name,broadcast_date,"
        "province_name,radio_station,ad_duration_seconds,spots_aired,"
        "gross_media_cost,net_media_cost,retail_banner,currency_code",
        (
            "001",
            "CMP002",
            "Weekly, Deals",
            "2023-07-13",
            "Québec",
            "Classic FM 96.1 - Montreal",
            "030",
            "003",
            "00100.00",
            "00080.00",
            "IGA Extra",
            "CAD",
        ),
    ),
    (
        "TV",
        "tv_record_id_PK_SK,campaign_id_NK,campaign_name,broadcast_date,"
        "province_name,tv_network,spots_aired,gross_media_cost,net_media_cost,"
        "retail_banner,currency_code",
        (
            "001",
            "CMP002",
            "Weekly, Deals",
            "2023-07-13",
            "Québec",
            "C.B.C.",
            "003",
            "00100.00",
            "00080.00",
            "IGA Extra",
            "CAD",
        ),
    ),
)


class MediaCsvReaderTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        """Share one local Spark session across all CSV reader tests."""
        cls.spark = (
            SparkSession.builder.master("local[1]")
            .appName("Media Silver CSV reader tests")
            .getOrCreate()
        )
        cls.addClassCleanup(cls.spark.stop)

    @staticmethod
    def write_fixture(source: Path, header: str, row: tuple[str, ...]) -> None:
        """Write one sample row with realistic CSV quoting and encoding."""
        with source.open("w", encoding="windows-1252", newline="") as csv_file:
            writer = csv.writer(csv_file)
            writer.writerow(header.split(","))
            writer.writerow(row)

    def test_preserves_raw_values(self) -> None:
        """Check the expected header, string types, and unchanged values."""
        for platform, header, expected_row in CSV_CASES:
            with self.subTest(platform=platform):
                with tempfile.TemporaryDirectory() as folder:
                    source = Path(folder) / f"{platform}.csv"
                    self.write_fixture(source, header, expected_row)
                    expected_columns = tuple(header.split(","))

                    records = read_media_csv(
                        self.spark,
                        str(source),
                        expected_columns,
                        platform=platform,
                    )

                    self.assertEqual(tuple(records.columns), expected_columns)
                    for field in records.schema:
                        self.assertIsInstance(
                            field.dataType,
                            StringType,
                            f"{platform}: expected {field.name} to be a string",
                        )

                    actual_rows = [tuple(row) for row in records.collect()]
                    self.assertEqual(actual_rows, [expected_row])

    def test_rejects_unexpected_header(self) -> None:
        """Check that replacing an expected column name raises a header error."""
        for platform, header, expected_row in CSV_CASES:
            with self.subTest(platform=platform):
                with tempfile.TemporaryDirectory() as folder:
                    source = Path(folder) / f"{platform}.csv"
                    wrong_header = header.replace(
                        "currency_code", "unexpected_currency"
                    )
                    self.write_fixture(source, wrong_header, expected_row)

                    with self.assertRaisesRegex(ValueError, "Unexpected .* CSV header"):
                        read_media_csv(
                            self.spark,
                            str(source),
                            tuple(header.split(",")),
                            platform=platform,
                        )