"""Test media Bronze CSV readers with local Spark."""

import csv
import tempfile
import unittest
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.types import StringType

from media.src.bronze.flyers_ingestion import read_flyers_csv
from media.src.bronze.google_ads_ingestion import read_google_ads_csv
from media.src.bronze.meta_ingestion import read_meta_csv
from media.src.bronze.pinterest_ingestion import read_pinterest_csv
from media.src.bronze.radio_ingestion import read_radio_csv
from media.src.bronze.tv_ingestion import read_tv_csv

BRONZE_CASES = (
    (
        "Meta",
        read_meta_csv,
        "meta_record_id_PK_SK,campaign_id,campaign_name,spend_date,"
        "province_name,amount_spent,retail_banner,currency_code",
        ("001", "CMP002", "Weekly, Deals", "2023-07-13", "Québec", "001.50", "IGA Extra", "CAD"),
    ),
    (
        "Pinterest",
        read_pinterest_csv,
        "pinterest_record_id_PK_SK,pin_campaign_id,pin_campaign_name,spend_date,"
        "province_name,pinterest_spend,retail_banner,currency_code",
        ("001", "CMP002", "Weekly, Deals", "2023-07-13", "Québec", "001.50", "IGA Extra", "CAD"),
    ),
    (
        "Google Ads",
        read_google_ads_csv,
        "google_ads_record_id_PK_SK,campaign_id_NK,campaign_name,report_date,"
        "province_name,amount_spent,currency_code,retail_banner",
        ("001", "CMP002", "Weekly, Deals", "2023-07-13", "Québec", "001.50", "CAD", "IGA Extra"),
    ),
    (
        "Flyers",
        read_flyers_csv,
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
        read_radio_csv,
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
        read_tv_csv,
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


class BronzeIngestionTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.master("local[1]")
            .appName("Media Bronze ingestion tests")
            .getOrCreate()
        )

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    @staticmethod
    def write_fixture(source, header, row):
        with source.open("w", encoding="windows-1252", newline="") as file:
            writer = csv.writer(file)
            writer.writerow(header.split(","))
            writer.writerow(row)

    def test_preserves_raw_values(self):
        for platform, read_csv, header, expected in BRONZE_CASES:
            with self.subTest(platform=platform), tempfile.TemporaryDirectory() as folder:
                source = Path(folder) / f"{platform}.csv"
                self.write_fixture(source, header, expected)

                records = read_csv(self.spark, str(source))

                self.assertEqual(records.columns, header.split(","))
                self.assertTrue(
                    all(isinstance(field.dataType, StringType) for field in records.schema)
                )
                self.assertEqual(
                    [tuple(row) for row in records.collect()],
                    [expected],
                )

    def test_rejects_unexpected_header(self):
        for platform, read_csv, header, expected in BRONZE_CASES:
            with self.subTest(platform=platform), tempfile.TemporaryDirectory() as folder:
                source = Path(folder) / f"{platform}.csv"
                wrong_header = header.replace("currency_code", "unexpected_currency")
                self.write_fixture(source, wrong_header, expected)

                with self.assertRaisesRegex(ValueError, "Unexpected .* CSV header"):
                    read_csv(self.spark, str(source))