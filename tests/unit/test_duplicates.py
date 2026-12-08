"""Verify reusable source-copy and record-ID handling."""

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
    def setUpClass(cls):
        cls.spark = SparkSession.builder.master("local[1]").appName("Duplicate tests").getOrCreate()

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_exact_copies_are_counted_and_removed(self):
        source = self.spark.sql("""
            SELECT * FROM VALUES ('1', '10.00'), ('1', '10.00'), ('1', '20.00')
            AS rows(source_record_id, spend_amount)
        """)
        self.assertEqual(identify_exact_duplicates(source).first().copy_count, 2)
        self.assertEqual(remove_exact_duplicates(source).count(), 2)

    def test_merges_distinct_amounts_and_keeps_conflicts_for_review(self):
        source = self.spark.sql("""
            SELECT source_platform, source_record_id, province,
                   CAST(amount AS DECIMAL(18, 2)) AS spend_amount
            FROM VALUES
              ('Meta', 'A', 'Ontario', 100),
              ('Meta', 'A', 'Ontario', 50),
              ('Meta', 'B', 'Ontario', 100),
              ('Meta', 'B', 'Quebec', 50),
              ('TV', 'A', 'Ontario', 20),
              ('Meta', 'C', 'Ontario', 12),
              ('Meta', 'C', 'Ontario', 12)
            AS rows(source_platform, source_record_id, province, amount)
        """)
        repeated = identify_duplicate_record_ids(source)
        self.assertCountEqual(
            [(r.source_platform, r.source_record_id) for r in repeated.collect()],
            [("Meta", "A"), ("Meta", "B"), ("Meta", "C")],
        )
        with self.assertRaisesRegex(ValueError, "repeated"):
            validate_record_id_uniqueness(source)

        accepted, review = consolidate_duplicate_record_ids(source, ["spend_amount"])
        self.assertEqual(accepted.dtypes, source.dtypes)
        self.assertCountEqual(
            [(r.source_platform, r.source_record_id, r.spend_amount) for r in accepted.collect()],
            [("Meta", "A", Decimal("150.00")), ("TV", "A", Decimal("20.00"))],
        )
        self.assertCountEqual(
            [r.source_record_id for r in review.collect()], ["B", "B", "C", "C"]
        )
        validate_record_id_uniqueness(accepted)

    def test_consolidates_two_cost_columns(self):
        source = self.spark.sql("""
            SELECT source_platform, source_record_id, province,
                   CAST(gross AS DECIMAL(18, 2)) AS gross_media_cost,
                   CAST(net AS DECIMAL(18, 2)) AS net_media_cost
            FROM VALUES ('TV', 'B', 'Quebec', 100, 90), ('TV', 'B', 'Quebec', 50, 40)
            AS rows(source_platform, source_record_id, province, gross, net)
        """)
        accepted, review = consolidate_duplicate_record_ids(
            source, ["gross_media_cost", "net_media_cost"]
        )
        row = accepted.first()
        self.assertEqual(row.gross_media_cost, Decimal("150.00"))
        self.assertEqual(row.net_media_cost, Decimal("130.00"))
        self.assertEqual(review.count(), 0)
