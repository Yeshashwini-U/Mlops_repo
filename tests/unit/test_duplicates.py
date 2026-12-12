"""Verify exact-copy and repeated-record-ID handling in Media Silver.

Purpose
    Check that duplicate records are removed, consolidated, or retained
    for review according to the shared duplicate rules.

Input
    Small in-memory DataFrames created in a local Spark session.

Checks
    1. Count exact copies and retain one copy of each distinct row.
    2. Detect repeated IDs within each platform.
    3. Consolidate compatible rows and retain conflicts for review.
    4. Preserve decimal column types and consolidate multiple cost columns.
"""

import unittest
from decimal import Decimal

from pyspark.sql import SparkSession

from media.src.silver.common.duplicate_handling import (
    consolidate_duplicate_record_ids,
    identify_duplicate_record_ids,
    identify_exact_duplicates,
    remove_exact_duplicates,
    validate_record_id_uniqueness,
)


class DuplicateHandlingTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        """Share one Spark session across the duplicate handling tests."""
        cls.spark = (
            SparkSession.builder.master("local[1]")
            .appName("Media duplicate handling tests")
            .getOrCreate()
        )
        cls.addClassCleanup(cls.spark.stop)

    def test_exact_copies_are_counted_and_removed(self) -> None:
        """Check that only the exact copy is removed."""
        source = self.spark.createDataFrame(
            [("1", "10.00"), ("1", "10.00"), ("1", "20.00")],
            "source_record_id string, spend_amount string",
        )

        duplicates = identify_exact_duplicates(source)
        retained = remove_exact_duplicates(source)

        self.assertCountEqual(
            [tuple(row) for row in duplicates.collect()],
            [("1", "10.00", 2)],
        )
        self.assertCountEqual(
            [tuple(row) for row in retained.collect()],
            [("1", "10.00"), ("1", "20.00")],
        )

    def test_merges_distinct_amounts_and_keeps_conflicts_for_review(self) -> None:
        """Check consolidation, platform isolation, and unresolved duplicates."""
        source = self.spark.createDataFrame(
            [
                ("Meta", "A", "Ontario", Decimal("100.00")),
                ("Meta", "A", "Ontario", Decimal("50.00")),
                ("Meta", "B", "Ontario", Decimal("100.00")),
                ("Meta", "B", "Quebec", Decimal("50.00")),
                ("TV", "A", "Ontario", Decimal("20.00")),
                ("Meta", "C", "Ontario", Decimal("12.00")),
                ("Meta", "C", "Ontario", Decimal("12.00")),
            ],
            "source_platform string, source_record_id string, province string, "
            "spend_amount decimal(18, 2)",
        )

        repeated = identify_duplicate_record_ids(source)
        self.assertCountEqual(
            [tuple(row) for row in repeated.collect()],
            [("Meta", "A", 2), ("Meta", "B", 2), ("Meta", "C", 2)],
        )

        with self.assertRaisesRegex(ValueError, "repeated"):
            validate_record_id_uniqueness(source)

        accepted, review = consolidate_duplicate_record_ids(source, ["spend_amount"])

        self.assertEqual(accepted.dtypes, source.dtypes)
        self.assertCountEqual(
            [tuple(row) for row in accepted.collect()],
            [
                ("Meta", "A", "Ontario", Decimal("150.00")),
                ("TV", "A", "Ontario", Decimal("20.00")),
            ],
        )
        self.assertCountEqual(
            [tuple(row) for row in review.collect()],
            [
                ("Meta", "B", "Ontario", Decimal("100.00")),
                ("Meta", "B", "Quebec", Decimal("50.00")),
                ("Meta", "C", "Ontario", Decimal("12.00")),
                ("Meta", "C", "Ontario", Decimal("12.00")),
            ],
        )
        validate_record_id_uniqueness(accepted)

    def test_consolidates_two_cost_columns(self) -> None:
        """Check that gross and net costs are summed independently."""
        source = self.spark.createDataFrame(
            [
                ("TV", "B", "Quebec", Decimal("100.00"), Decimal("90.00")),
                ("TV", "B", "Quebec", Decimal("50.00"), Decimal("40.00")),
            ],
            "source_platform string, source_record_id string, province string, "
            "gross_media_cost decimal(18, 2), net_media_cost decimal(18, 2)",
        )

        accepted, review = consolidate_duplicate_record_ids(
            source,
            ["gross_media_cost", "net_media_cost"],
        )

        self.assertEqual(accepted.dtypes, source.dtypes)
        self.assertEqual(
            [tuple(row) for row in accepted.collect()],
            [("TV", "B", "Quebec", Decimal("150.00"), Decimal("130.00"))],
        )
        self.assertEqual(review.take(1), [])