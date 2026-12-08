"""Verify reusable date, campaign, geography, spend, FX and quarantine rules."""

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
    fill_fx_rates,
    identify_spend_spikes,
    standardize_amounts,
    standardize_values,
)
from media.src.silver.quarantine.quarantine_handler import split_quarantine


class ValueStandardizationTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.master("local[1]")
            .appName("Media value tests")
            .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")
            .config("spark.sql.shuffle.partitions", "2")
            .getOrCreate()
        )

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_dates_fiscal_boundaries_and_currency_aliases(self):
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
        rows = {
            r.spend_date_raw: r
            for r in standardize_values(source).collect()
        }
        self.assertEqual(rows["2024-05-04"].fiscal_year, 2024)
        self.assertEqual(rows["2024-05-04"].currency_code, "CAD")
        self.assertEqual(rows["2024-05-05"].fiscal_year, 2025)
        self.assertEqual(rows["2024-05-05"].currency_code, "USD")
        self.assertEqual(rows["08-Jun-2023"].spend_date, date(2023, 6, 8))
        self.assertEqual(rows["01/11/2024"].date_status, "ambiguous")
        self.assertEqual(rows["2025-05-04"].date_status, "out_of_fiscal_range")
        self.assertEqual(rows["not-a-date"].date_status, "invalid")
        self.assertEqual(rows[None].date_status, "missing")

    def test_campaign_id_and_official_name(self):
        source = self.spark.sql("""
            SELECT * FROM VALUES ('CMP-007', 'value-licious'), ('CMP999', 'Unknown')
            AS rows(campaign_id, campaign_name)
        """)
        master = self.spark.sql("""
            SELECT 'CMP007' AS campaign_id, 'Valuelicious' AS campaign_name
        """)
        result = standardize_campaign_names(standardize_campaigns(source, master), master)
        rows = {r.campaign_id: r for r in result.collect()}

        self.assertEqual(rows["CMP007"].campaign_id_raw, "CMP-007")
        self.assertEqual(rows["CMP007"].campaign_id_status, "standardized")
        self.assertEqual(rows["CMP007"].campaign_name_raw, "value-licious")
        self.assertEqual(rows["CMP007"].campaign_name, "Valuelicious")
        self.assertEqual(rows["CMP999"].campaign_id_status, "unmatched")

    def test_official_geography_names_and_pair_eligibility(self):
        source = self.spark.sql("""
            SELECT * FROM VALUES
                ('B.C.', 'Fresh Co'),
                ('Ontario', 'Freshco'),
                ('ON', 'Sobeys Capital'),
                ('Canada', 'Sobeys')
            AS rows(province, banner)
        """)
        reference = self.spark.sql("""
            SELECT * FROM VALUES
                ('BC', 'British Columbia', 'FreshCo'),
                ('ON', 'Ontario', 'Sobeys')
            AS rows(Province_Code, Province, Banner)
        """)
        result = validate_province_banner_pair(
            standardize_province_banner(source, reference), reference
        )
        rows = {r.province_raw: r for r in result.collect()}
        self.assertEqual(rows["B.C."].province, "British Columbia")
        self.assertEqual(rows["B.C."].banner, "FreshCo")
        self.assertTrue(rows["B.C."].province_banner_pair_ok)
        self.assertTrue(rows["Ontario"].province_ok and rows["Ontario"].banner_ok)
        self.assertFalse(rows["Ontario"].province_banner_pair_ok)
        self.assertEqual(rows["ON"].banner, "Sobeys")
        self.assertFalse(rows["Canada"].province_ok)

    def test_amount_parser_and_spend_rules(self):
        source = self.spark.sql("""
            SELECT * FROM VALUES
              ('formatted', 'CAD 1,247.31', 'CAD'),
              ('missing', CAST(NULL AS STRING), CAST(NULL AS STRING)),
              ('negative', '-12.25', 'CAD'),
              ('malformed', '12,34.56', 'CAD')
            AS rows(id, spend_amount, currency_code)
        """)
        result = apply_spend_rules(standardize_amounts(source, "Meta"), ["spend_amount"])
        rows = {r.id: r for r in result.collect()}
        self.assertEqual(rows["formatted"].spend_amount, Decimal("1247.31"))
        self.assertEqual(rows["missing"].spend_amount, Decimal("0.00"))
        self.assertEqual(rows["missing"].currency_code, "CAD")
        self.assertEqual(rows["negative"].spend_amount_status, "negative")
        self.assertEqual(rows["negative"].spend_amount, Decimal("-12.25"))
        self.assertEqual(rows["malformed"].spend_amount_status, "invalid")
        self.assertIsNone(rows["malformed"].spend_amount)

    def test_fx_carries_prior_rates_and_flags_unsupported_currency(self):
        rates = self.spark.sql("""
            SELECT * FROM VALUES
                (DATE '2024-05-10', 'USD', 1.35),
                (DATE '2024-05-10', 'EUR', 1.48),
                (DATE '2024-05-13', 'USD', 1.40)
            AS rates(rate_date, source_currency, cad_per_unit)
        """)
        source = self.spark.sql("""
            SELECT id, spend_date, currency_code, CAST(amount AS DECIMAL(18, 2)) AS spend_amount
            FROM VALUES
                ('usd', DATE '2024-05-12', 'USD', 100),
                ('eur', DATE '2024-05-12', 'EUR', 100),
                ('cad', DATE '2024-05-12', 'CAD', 100),
                ('early', DATE '2024-05-09', 'USD', 100),
                ('unsupported', DATE '2024-05-12', 'XXX', 100)
            AS rows(id, spend_date, currency_code, amount)
        """)
        rows = {r.id: r for r in convert_spend_to_cad(source, fill_fx_rates(rates)).collect()}
        for name, expected in [("usd", "135.00"), ("eur", "148.00"), ("cad", "100.00")]:
            self.assertEqual(rows[name].currency_code, "CAD")
            self.assertEqual(rows[name].spend_amount, Decimal(expected))
        self.assertEqual(rows["early"].fx_quarantine_reason, "fx_rate_missing")
        self.assertEqual(rows["unsupported"].fx_quarantine_reason, "currency_unsupported")

    def test_spike_threshold_and_minimum_group_size(self):
        source = self.spark.sql("""
            SELECT * FROM VALUES
                ('A', 10), ('A', 10), ('A', 10), ('A', 100), ('A', 101),
                ('B', 10), ('B', 10000)
            AS rows(campaign_id, spend_amount)
        """)
        spikes = identify_spend_spikes(source, ["campaign_id"], "spend_amount", 10, 5)
        self.assertEqual([(r.campaign_id, r.spend_amount) for r in spikes.collect()], [("A", 101)])

    def test_quarantine_collects_multiple_reasons_and_projects_silver(self):
        source = self.spark.sql("""
            SELECT id, date_status, campaign_id_status, province_ok, banner_ok,
                   province_banner_pair_ok, fx_quarantine_reason, spend_amount_status,
                   CAST(amount AS DECIMAL(18, 2)) AS spend_amount
            FROM VALUES
              ('valid', 'valid', 'exact', true, true, true, NULL, 'valid', 10),
              ('invalid', 'invalid', 'unmatched', true, true, false,
               'currency_unsupported', 'negative', -10)
            AS rows(id, date_status, campaign_id_status, province_ok, banner_ok,
                    province_banner_pair_ok, fx_quarantine_reason, spend_amount_status, amount)
        """)
        columns = ["id", "spend_amount"]
        silver, quarantine = split_quarantine(source, columns)
        self.assertEqual(silver.columns, columns)
        self.assertEqual(silver.first().id, "valid")
        self.assertCountEqual(
            quarantine.first().quarantine_reasons,
            [
                "campaign_id_unmatched", "date_invalid", "province_banner_pair_invalid",
                "currency_unsupported", "spend_amount_negative",
            ],
        )
