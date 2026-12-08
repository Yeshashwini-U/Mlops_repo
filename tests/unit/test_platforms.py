"""Exercise the shared header mapping for every media platform."""

import unittest

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from media.src.silver.common.column_standardization import standardize_columns


PLATFORM_FIELDS = {
    "Meta": (
        {"meta_record_id_PK_SK": "source_record_id", "amount_spent": "spend_amount"},
        [],
    ),
    "Pinterest": (
        {
            "pinterest_record_id_PK_SK": "source_record_id",
            "pin_campaign_id": "campaign_id",
            "pin_campaign_name": "campaign_name",
            "pinterest_spend": "spend_amount",
        },
        [],
    ),
    "Google Ads": (
        {
            "google_ads_record_id_PK_SK": "source_record_id",
            "campaign_id_NK": "campaign_id",
            "report_date": "spend_date",
            "amount_spent": "spend_amount",
        },
        [],
    ),
    "Flyers": (
        {
            "flyer_record_id_PK_SK": "source_record_id",
            "campaign_id_NK": "campaign_id",
            "flyer_campaign_name": "campaign_name",
            "distribution_date": "spend_date",
        },
        ["distribution_type", "copies_distributed", "distribution_cost", "printing_cost"],
    ),
    "TV": (
        {
            "tv_record_id_PK_SK": "source_record_id",
            "campaign_id_NK": "campaign_id",
            "broadcast_date": "spend_date",
        },
        ["tv_network", "spots_aired", "gross_media_cost", "net_media_cost"],
    ),
    "Radio": (
        {
            "radio_record_id_PK_SK": "source_record_id",
            "campaign_id_NK": "campaign_id",
            "broadcast_date": "spend_date",
        },
        ["radio_station", "ad_duration_seconds", "spots_aired", "gross_media_cost", "net_media_cost"],
    ),
}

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
    def setUpClass(cls):
        cls.spark = SparkSession.builder.master("local[1]").appName("Platform mapping tests").getOrCreate()

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def source(self, platform):
        renamed, extras = PLATFORM_FIELDS[platform]
        fields = COMMON_RAW_FIELDS | {target: name for name, target in renamed.items()}
        fields.update({name: name for name in extras})
        df = self.spark.range(1).select(
            *[F.lit(raw_name).alias(raw_name) for raw_name in fields.values()]
        )
        return df, fields

    def test_all_six_platforms_use_their_mappings(self):
        for platform in PLATFORM_FIELDS:
            with self.subTest(platform=platform):
                source, fields = self.source(platform)
                result = standardize_columns(source, platform)
                self.assertEqual(result.columns, [*fields, "source_platform"])
                self.assertEqual(result.first().asDict(), fields | {"source_platform": platform})

    def test_rejects_missing_required_field(self):
        source, _ = self.source("Meta")
        with self.assertRaisesRegex(ValueError, "spend_amount"):
            standardize_columns(source.drop("amount_spent"), "Meta")

    def test_rejects_rename_collisions(self):
        source, _ = self.source("Meta")
        source = source.withColumn("source_record_id", F.lit("already present"))
        with self.assertRaisesRegex(ValueError, "Duplicate"):
            standardize_columns(source, "Meta")

    def test_rejects_unsupported_platform(self):
        source, _ = self.source("Meta")
        with self.assertRaisesRegex(ValueError, "Unsupported"):
            standardize_columns(source, "Unknown platform")
