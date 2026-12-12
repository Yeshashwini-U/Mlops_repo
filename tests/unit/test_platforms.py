"""Verify the shared Silver column mappings for all six media platforms.

Purpose
    Check that each platform's raw headers map to the expected Silver columns.

Input
    One-row DataFrames with source column names and the mappings in config/media.yml.

Checks
    1. Verify the output column names, column order, and source platform.
    2. Check that each source value lands in the expected output column.
    3. Confirm that missing required fields, duplicate output names, and
       unsupported platforms raise clear errors.
"""

import unittest

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from media.src.silver.common.column_standardization import standardize_columns


# Each platform defines its expected raw-to-Silver renames and extra fields.
PLATFORM_FIELDS = {
    "Meta": (
        {
            "meta_record_id_PK_SK": "source_record_id",
            "amount_spent": "spend_amount",
        },
        (),
    ),
    "Pinterest": (
        {
            "pinterest_record_id_PK_SK": "source_record_id",
            "pin_campaign_id": "campaign_id",
            "pin_campaign_name": "campaign_name",
            "pinterest_spend": "spend_amount",
        },
        (),
    ),
    "Google Ads": (
        {
            "google_ads_record_id_PK_SK": "source_record_id",
            "campaign_id_NK": "campaign_id",
            "report_date": "spend_date",
            "amount_spent": "spend_amount",
        },
        (),
    ),
    "Flyers": (
        {
            "flyer_record_id_PK_SK": "source_record_id",
            "campaign_id_NK": "campaign_id",
            "flyer_campaign_name": "campaign_name",
            "distribution_date": "spend_date",
        },
        ("distribution_type", "copies_distributed", "distribution_cost", "printing_cost"),
    ),
    "TV": (
        {
            "tv_record_id_PK_SK": "source_record_id",
            "campaign_id_NK": "campaign_id",
            "broadcast_date": "spend_date",
        },
        ("tv_network", "spots_aired", "gross_media_cost", "net_media_cost"),
    ),
    "Radio": (
        {
            "radio_record_id_PK_SK": "source_record_id",
            "campaign_id_NK": "campaign_id",
            "broadcast_date": "spend_date",
        },
        (
            "radio_station",
            "ad_duration_seconds",
            "spots_aired",
            "gross_media_cost",
            "net_media_cost",
        ),
    ),
}

# The keys are expected Silver headers and the values are raw headers.
COMMON_RAW_FIELDS = {
    "campaign_id": "campaign_id",
    "campaign_name": "campaign_name",
    "spend_date": "spend_date",
    "province": "province_name",
    "banner": "retail_banner",
    "currency_code": "currency_code",
}


class PlatformColumnTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        """Share one Spark session across the platform mapping tests."""
        cls.spark = (
            SparkSession.builder.master("local[1]")
            .appName("Media platform mapping tests")
            .getOrCreate()
        )
        cls.addClassCleanup(cls.spark.stop)

    def source(self, platform: str) -> tuple[DataFrame, dict[str, str]]:
        """Build a source row and its expected values after renaming."""
        platform_renames, extra_fields = PLATFORM_FIELDS[platform]
        expected_fields = COMMON_RAW_FIELDS | {
            silver_name: raw_name
            for raw_name, silver_name in platform_renames.items()
        }
        expected_fields.update({name: name for name in extra_fields})

        # Use each raw header as its sample value to trace where it lands.
        source = self.spark.range(1).select(
            *[F.lit(raw_name).alias(raw_name) for raw_name in expected_fields.values()]
        )
        return source, expected_fields

    def test_all_six_platforms_use_their_mappings(self) -> None:
        """Check header order and value placement for each platform."""
        for platform in PLATFORM_FIELDS:
            with self.subTest(platform=platform):
                source, expected_fields = self.source(platform)
                result = standardize_columns(source, platform)
                expected_row = expected_fields | {"source_platform": platform}

                self.assertEqual(result.columns, list(expected_row))
                self.assertEqual(result.first().asDict(), expected_row)

    def test_rejects_missing_required_field(self) -> None:
        """Check that the error identifies the missing Silver field."""
        source, _ = self.source("Meta")

        with self.assertRaisesRegex(ValueError, "spend_amount"):
            standardize_columns(source.drop("amount_spent"), "Meta")

    def test_rejects_rename_collisions(self) -> None:
        """Check that a rename cannot produce duplicate output columns."""
        source, _ = self.source("Meta")
        source = source.withColumn("source_record_id", F.lit("already present"))

        with self.assertRaisesRegex(ValueError, "Duplicate"):
            standardize_columns(source, "Meta")

    def test_rejects_unsupported_platform(self) -> None:
        """Check that a platform without a configured mapping is rejected."""
        source, _ = self.source("Meta")

        with self.assertRaisesRegex(ValueError, "Unsupported"):
            standardize_columns(source, "Unknown platform")