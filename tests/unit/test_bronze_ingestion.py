"""Test the Meta Bronze CSV reader with local Spark."""

import tempfile
import unittest
from pathlib import Path

from pyspark.sql import SparkSession

from media.src.bronze.meta_ingestion import read_meta_csv


HEADER = (
    "meta_record_id_PK_SK,campaign_id,campaign_name,spend_date,"
    "province_name,amount_spent,retail_banner,currency_code"
)


class MetaIngestionTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.master("local[1]")
            .appName("Meta Bronze tests")
            .getOrCreate()
        )

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_preserves_raw_values(self):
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

        with tempfile.TemporaryDirectory() as folder:
            source = Path(folder) / "Meta.csv"
            raw_csv = (
                HEADER + '\n001,CMP002,"Weekly, Deals",2023-07-13,'
                "Québec,001.50,IGA Extra,CAD\n"
            )
            source.write_bytes(raw_csv.encode("windows-1252"))

            records = read_meta_csv(self.spark, str(source))

            self.assertEqual(records.columns, HEADER.split(","))
            self.assertEqual(tuple(records.first()), expected)

    def test_rejects_unexpected_header(self):
        with tempfile.TemporaryDirectory() as folder:
            source = Path(folder) / "Meta.csv"
            source.write_text("wrong_header\nvalue\n", encoding="ascii")

            with self.assertRaisesRegex(ValueError, "Unexpected Meta CSV header"):
                read_meta_csv(self.spark, str(source))