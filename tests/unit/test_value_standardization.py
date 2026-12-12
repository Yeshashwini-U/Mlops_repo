"""Verify shared Media Silver value and quarantine rules.

Purpose
    Check that media records are standardized consistently and that rejected
    rows retain their quarantine reasons.

Input
    Small in-memory Spark fixtures and the configured rules in config/media.yml.

Checks
    1. Parse dates, assign fiscal years, and standardize currency aliases.
    2. Confirm campaign and province-banner matches against reference data.
    3. Parse spend amounts, apply defaults, and verify fiscal-year FX rates.
    4. Check spend-spike thresholds and the Silver and quarantine outputs.
"""

import unittest
from datetime import date
from decimal import Decimal

from pyspark.sql import SparkSession

from media.src.silver.common.column_standardization import (
    standardize_campaign_names,
    standardize_campaigns,
    standardize_province_banner,
    validate_province_banner_pair,
)
from media.src.silver.common.value_standardization import (
    apply_spend_rules,
    convert_spend_to_cad,
    identify_spend_spikes,
    standardize_amounts,
    standardize_values,
)
from media.src.silver.quarantine.quarantine_handler import split_quarantine


class ValueStandardizationTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        """Share one Spark session with the pipeline's date parser setting."""
        cls.spark = (
            SparkSession.builder.master("local[1]")
            .appName("Media value standardization tests")
            .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")
            .config("spark.sql.shuffle.partitions", "2")
            .getOrCreate()
        )
        cls.addClassCleanup(cls.spark.stop)

    def test_dates_fiscal_boundaries_and_currency_aliases(self) -> None:
        """Check fiscal year boundaries, date formats, and currency aliases."""
        source = self.spark.sql("""
            SELECT 'Meta' AS source_platform, spend_date, currency_code
            FROM VALUES
                ('2024-05-04', 'CAD$'),
                ('2024-05-05', 'US$'),
                ('08-Jun-2023', 'cad'),
                ('01/11/2024', 'EUR'),
                ('2025-05-04', 'CAD'),
                ('not-a-date', 'XXX'),
                (CAST(NULL AS STRING), 'CAD')
            AS rows(spend_date, currency_code)
        """)

        result = standardize_values(source)
        by_raw_date = {row.spend_date_raw: row for row in result.collect()}

        self.assertEqual(by_raw_date["2024-05-04"].fiscal_year, 2024)
        self.assertEqual(by_raw_date["2024-05-04"].currency_code, "CAD")
        self.assertEqual(by_raw_date["2024-05-05"].fiscal_year, 2025)
        self.assertEqual(by_raw_date["2024-05-05"].currency_code, "USD")
        self.assertEqual(by_raw_date["08-Jun-2023"].spend_date, date(2023, 6, 8))

        slash_date = by_raw_date["01/11/2024"]
        self.assertEqual(slash_date.spend_date, date(2024, 11, 1))
        self.assertEqual(slash_date.date_status, "valid")
        self.assertEqual(slash_date.fiscal_year, 2025)

        self.assertEqual(by_raw_date["2025-05-04"].date_status, "out_of_fiscal_range")
        self.assertEqual(by_raw_date["not-a-date"].date_status, "invalid")
        self.assertEqual(by_raw_date[None].date_status, "missing")

    def test_campaign_id_and_official_name(self) -> None:
        """Check that a confirmed ID correction also brings in the official name."""
        source = self.spark.createDataFrame(
            [("CMP-007", "value-licious"), ("CMP999", "Unknown")],
            "campaign_id string, campaign_name string",
        )
        master = self.spark.createDataFrame(
            [("CMP007", "Valuelicious")],
            "campaign_id string, campaign_name string",
        )

        matched = standardize_campaigns(source, master)
        result = standardize_campaign_names(matched, master)
        by_campaign = {row.campaign_id: row for row in result.collect()}

        corrected = by_campaign["CMP007"]
        self.assertEqual(corrected.campaign_id_raw, "CMP-007")
        self.assertEqual(corrected.campaign_id_status, "standardized")
        self.assertEqual(corrected.campaign_name_raw, "value-licious")
        self.assertEqual(corrected.campaign_name, "Valuelicious")
        self.assertEqual(by_campaign["CMP999"].campaign_id_status, "unmatched")

    def test_official_geography_names_and_pair_eligibility(self) -> None:
        """Check aliases and confirm that recognized values form an allowed pair."""
        source = self.spark.createDataFrame(
            [
                ("B.C.", "Fresh Co"),
                ("Ontario", "Freshco"),
                ("ON", "Sobeys Capital"),
                ("Canada", "Sobeys"),
            ],
            "province string, banner string",
        )
        reference = self.spark.createDataFrame(
            [
                ("BC", "British Columbia", "FreshCo"),
                ("ON", "Ontario", "Sobeys"),
            ],
            "Province_Code string, Province string, Banner string",
        )

        standardized = standardize_province_banner(source, reference)
        result = validate_province_banner_pair(standardized, reference)
        by_raw_province = {row.province_raw: row for row in result.collect()}

        british_columbia = by_raw_province["B.C."]
        self.assertEqual(british_columbia.province, "British Columbia")
        self.assertEqual(british_columbia.banner, "FreshCo")
        self.assertTrue(british_columbia.province_banner_pair_ok)

        ontario = by_raw_province["Ontario"]
        self.assertTrue(ontario.province_ok)
        self.assertTrue(ontario.banner_ok)
        self.assertFalse(ontario.province_banner_pair_ok)

        self.assertEqual(by_raw_province["ON"].banner, "Sobeys")
        self.assertFalse(by_raw_province["Canada"].province_ok)

    def test_amount_parser_and_spend_rules(self) -> None:
        """Check formatted, missing, negative, and malformed amounts."""
        source = self.spark.createDataFrame(
            [
                ("formatted", "CAD 1,247.31", "CAD"),
                ("missing", None, None),
                ("negative", "-12.25", "CAD"),
                ("malformed", "12,34.56", "CAD"),
            ],
            "id string, spend_amount string, currency_code string",
        )

        parsed = standardize_amounts(source, "Meta")
        result = apply_spend_rules(parsed, ["spend_amount"])
        by_id = {row.id: row for row in result.collect()}

        self.assertEqual(by_id["formatted"].spend_amount, Decimal("1247.31"))
        self.assertEqual(by_id["missing"].spend_amount, Decimal("0.00"))
        self.assertEqual(by_id["missing"].currency_code, "CAD")
        self.assertEqual(by_id["negative"].spend_amount_status, "negative")
        self.assertEqual(by_id["negative"].spend_amount, Decimal("-12.25"))
        self.assertEqual(by_id["malformed"].spend_amount_status, "invalid")
        self.assertIsNone(by_id["malformed"].spend_amount)

    def test_fx_uses_fixed_rates_by_fiscal_year(self) -> None:
        """Check USD and EUR conversion, existing CAD, and unsupported currency."""
        source = self.spark.sql("""
            SELECT id, 'Meta' AS source_platform, spend_date, currency_code,
                   CAST(100 AS DECIMAL(18, 2)) AS spend_amount
            FROM VALUES
                ('usd_2024', '2024-05-04', 'USD'),
                ('usd_2025', '2024-05-05', 'USD'),
                ('eur_2024', '2024-05-04', 'EUR'),
                ('eur_2025', '01/11/2024', 'EUR'),
                ('cad', '2024-05-05', 'CAD'),
                ('unsupported', '2024-05-05', 'XXX')
            AS rows(id, spend_date, currency_code)
        """)

        converted = convert_spend_to_cad(standardize_values(source))
        by_id = {row.id: row for row in converted.collect()}
        expected_amounts = {
            "usd_2024": Decimal("135.00"),
            "usd_2025": Decimal("139.00"),
            "eur_2024": Decimal("146.00"),
            "eur_2025": Decimal("149.00"),
            "cad": Decimal("100.00"),
        }

        for row_id, expected_amount in expected_amounts.items():
            with self.subTest(row_id=row_id):
                row = by_id[row_id]
                self.assertEqual(row.spend_amount, expected_amount)
                self.assertEqual(row.currency_code, "CAD")
                self.assertIsNone(row.fx_quarantine_reason)

        self.assertEqual(
            by_id["unsupported"].fx_quarantine_reason,
            "currency_unsupported",
        )

    def test_spike_threshold_and_minimum_group_size(self) -> None:
        """Check that a spike exceeds the threshold in a sufficiently large group."""
        source = self.spark.createDataFrame(
            [
                ("A", 10),
                ("A", 10),
                ("A", 10),
                ("A", 100),
                ("A", 101),
                ("B", 10),
                ("B", 10000),
            ],
            "campaign_id string, spend_amount int",
        )

        spikes = identify_spend_spikes(
            source,
            group_columns=["campaign_id"],
            amount_column="spend_amount",
            multiplier=10,
            min_records=5,
        )

        self.assertEqual(
            [tuple(row) for row in spikes.select("campaign_id", "spend_amount").collect()],
            [("A", 101)],
        )

    def test_quarantine_collects_multiple_reasons_and_projects_silver(self) -> None:
        """Check that Silver keeps the requested columns and quarantine keeps reasons."""
        source = self.spark.sql("""
            SELECT id, date_status, campaign_id_status, province_ok, banner_ok,
                   province_banner_pair_ok, fx_quarantine_reason, spend_amount_status,
                   CAST(amount AS DECIMAL(18, 2)) AS spend_amount
            FROM VALUES
                ('valid', 'valid', 'exact', true, true, true, NULL, 'valid', 10),
                ('invalid', 'invalid', 'unmatched', true, true, false,
                 'currency_unsupported', 'negative', -10)
            AS rows(id, date_status, campaign_id_status, province_ok, banner_ok,
                    province_banner_pair_ok, fx_quarantine_reason,
                    spend_amount_status, amount)
        """)

        silver_columns = ["id", "spend_amount"]
        silver, quarantine = split_quarantine(source, silver_columns)

        self.assertEqual(silver.columns, silver_columns)
        self.assertEqual(
            [tuple(row) for row in silver.collect()],
            [("valid", Decimal("10.00"))],
        )

        quarantined_rows = quarantine.collect()
        self.assertEqual([row.id for row in quarantined_rows], ["invalid"])
        self.assertCountEqual(
            quarantined_rows[0].quarantine_reasons,
            [
                "campaign_id_unmatched",
                "date_invalid",
                "province_banner_pair_invalid",
                "currency_unsupported",
                "spend_amount_negative",
            ],
        )