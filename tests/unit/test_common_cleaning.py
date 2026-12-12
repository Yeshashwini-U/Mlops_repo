"""Verify the text cleanup shared by all media platforms in Silver.

Purpose
    Check that common cleaning normalizes text and preserves the columns,
    data types, and source values that need no cleanup.

Input
    Small in-memory DataFrames created in a local Spark session.

Checks
    1. Trim edge whitespace and collapse repeated ordinary spaces.
    2. Preserve accented characters, leading zeros, and non-string values.
    3. Convert blanks and whole-value missing markers to null.
    4. Replace tabs and line breaks with spaces and remove other controls.
"""

import unittest

from pyspark.sql import SparkSession


from media.src.silver.common.common_cleaning import clean_common_fields


class CommonCleaningTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        """Share one Spark session across the common cleaning tests."""
        cls.spark = (
            SparkSession.builder.master("local[1]")
            .appName("Common media cleaning tests")
            .getOrCreate()
        )
        cls.addClassCleanup(cls.spark.stop)

    def test_trims_whitespace_and_preserves_columns_and_types(self) -> None:
        """Check whitespace cleanup while preserving the schema and raw values."""
        source = self.spark.createDataFrame(
            [("\tWeekly  Deals\u00a0", " Québec ", " 001 ", "0.00", 7)],
            "campaign string, province string, record_id string, "
            "spend string, batch_number int",
        )

        cleaned = clean_common_fields(source)

        self.assertEqual(cleaned.columns, source.columns)
        self.assertEqual(cleaned.dtypes, source.dtypes)
        self.assertEqual(
            tuple(cleaned.first()),
            ("Weekly Deals", "Québec", "001", "0.00", 7),
        )

    def test_converts_blanks_to_null_and_preserves_existing_nulls(self) -> None:
        """Check empty text, whitespace-only text, and an existing null."""
        source = self.spark.createDataFrame(
            [("", " \t\u00a0 ", None)],
            "empty_value string, whitespace_value string, missing_value string",
        )

        cleaned = clean_common_fields(source)

        self.assertEqual(tuple(cleaned.first()), (None, None, None))

    def test_matches_missing_tokens_as_whole_values_only(self) -> None:
        """Check that placeholder words are matched only as complete values."""
        source = self.spark.createDataFrame(
            [
                (" N/A ",),
                ("NULL",),
                ("none",),
                ("None of the above",),
                ("FreshCo",),
                ("A  B",),
            ],
            "value string",
        )

        cleaned = clean_common_fields(source)
        actual_values = [row.value for row in cleaned.collect()]

        self.assertCountEqual(
            actual_values,
            [None, None, None, "None of the above", "FreshCo", "A B"],
        )

    def test_handles_control_characters(self) -> None:
        """Check that tabs separate words and other controls are removed."""
        source = self.spark.createDataFrame(
            [("Farm\tBoy\r\n", "IGA\x01")],
            "banner string, second_banner string",
        )

        cleaned = clean_common_fields(source)

        self.assertEqual(tuple(cleaned.first()), ("Farm Boy", "IGA"))