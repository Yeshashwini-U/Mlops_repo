"""Test media Bronze CSV readers with local Spark."""

import tempfile
import unittest
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.types import StringType

from media.src.bronze.meta_ingestion import read_meta_csv
from media.src.bronze.pinterest_ingestion import read_pinterest_csv
from media.src.bronze.google_ads_ingestion import read_google_ads_csv

BRONZE_CASES = (
    (
        "Meta",
        read_meta_csv,
        "meta_record_id_PK_SK,campaign_id,campaign_name,spend_date,"
        "province_name,amount_spent,retail_banner,currency_code",
    ),
    (
        "Pinterest",
        read_pinterest_csv,
        "pinterest_record_id_PK_SK,pin_campaign_id,pin_campaign_name,spend_date,"
        "province_name,pinterest_spend,retail_banner,currency_code",
    ),
    (
        "Google Ads",
        read_google_ads_csv,
        "google_ads_record_id_PK_SK,campaign_id_NK,campaign_name,report_date,"
        "province_name,amount_spent,currency_code,retail_banner",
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

    def test_preserves_raw_values(self):
        raw_row = '001,CMP002,"Weekly, Deals",2023-07-13,Québec,001.50,IGA Extra,CAD'
        expected = (
            "001",
            "CMP002",
            "Weekly, Deals",
            "2023-07-13",
            "Québec",
            "001.50",
            "IGA Extra",
            "CAD",
        )

        for platform, read_csv, header in BRONZE_CASES:
            with self.subTest(platform=platform), tempfile.TemporaryDirectory() as folder:
                source = Path(folder) / f"{platform}.csv"
                source.write_bytes(f"{header}\n{raw_row}\n".encode("windows-1252"))

                records = read_csv(self.spark, str(source))

                self.assertEqual(records.columns, header.split(","))
                self.assertTrue(
                    all(isinstance(field.dataType, StringType) for field in records.schema)
                )
                self.assertEqual([tuple(row) for row in records.collect()], [expected])

    def test_rejects_unexpected_header(self):
        for platform, read_csv, header in BRONZE_CASES:
            with self.subTest(platform=platform), tempfile.TemporaryDirectory() as folder:
                source = Path(folder) / f"{platform}.csv"
                wrong_header = header.replace("currency_code", "unexpected_currency")
                row = "001,CMP002,Weekly Deals,2023-07-13,Quebec,001.50,IGA Extra,CAD"
                source.write_text(f"{wrong_header}\n{row}\n", encoding="ascii")

                with self.assertRaisesRegex(ValueError, "Unexpected .* CSV header"):
                    read_csv(self.spark, str(source))