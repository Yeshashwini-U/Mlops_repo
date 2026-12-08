"""Tests for the basic cleaning shared by all media platforms."""

import unittest

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from media.src.silver.common.common_cleaning import clean_common_fields


class CommonCleaningTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.master("local[1]")
            .appName("Common media cleaning tests")
            .getOrCreate()
        )

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_trims_string_boundaries_and_preserves_raw_values(self):
        source = self.spark.range(1).select(
            F.lit("\tWeekly  Deals\u00a0").alias("campaign"),
            F.lit(" Québec ").alias("province"),
            F.lit(" 001 ").alias("record_id"),
            F.lit("0.00").alias("spend"),
            F.lit(7).alias("batch_number"),
        )

        cleaned = clean_common_fields(source)

        self.assertEqual(cleaned.columns, source.columns)
        self.assertEqual(cleaned.dtypes, source.dtypes)
        self.assertEqual(
            tuple(cleaned.first()),
            ("Weekly Deals", "Québec", "001", "0.00", 7),
        )

    def test_converts_blank_strings_to_null_and_preserves_existing_nulls(self):
        source = self.spark.range(1).select(
            F.lit("").alias("empty_value"),
            F.lit(" \t\u00a0 ").alias("whitespace_value"),
            F.lit(None).cast("string").alias("missing_value"),
        )

        self.assertEqual(
            tuple(clean_common_fields(source).first()),
            (None, None, None),
        )

    def test_matches_missing_tokens_as_whole_values_only(self):
        source = self.spark.sql("""
            SELECT * FROM VALUES (' N/A '), ('NULL'), ('none'),
            ('None of the above'), ('FreshCo'), ('A  B')
            AS rows(value)
        """)
        actual = [row.value for row in clean_common_fields(source).collect()]
        self.assertCountEqual(
            actual, [None, None, None, "None of the above", "FreshCo", "A B"]
        )

    def test_handles_internal_control_characters(self):
        source = self.spark.sql("""
            SELECT concat('Farm', chr(9), 'Boy', chr(13), chr(10)) AS banner,
                   concat('IGA', chr(1)) AS second_banner
        """)
        self.assertEqual(tuple(clean_common_fields(source).first()), ("Farm Boy", "IGA"))
