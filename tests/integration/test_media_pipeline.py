"""Run read-only integration checks on the published Media outputs.

Purpose
    Verify that the Media job preserves Bronze record IDs and reconciles
    Silver spend with weekly Gold spend for all six platforms.

Execution
    Run with pytest and Databricks Connect after the Media job completes.
    Set MMM_CATALOG and optionally MMM_MEDIA_BRONZE_PATH.

Checks
    1. Each Bronze CSV contains its expected record ID column and has data.
    2. Each nonblank Bronze record ID appears in Silver or quarantine.
    3. Every quarantined row has at least one rejection reason.
    4. Silver spend is nonnegative and weekly Gold spend is positive.
    5. Silver and Gold contain the same total CAD spend for each platform.
"""

import os

import pytest
from pyspark.sql import functions as F

from media.src.silver.common.common_cleaning import clean_common_fields


PLATFORMS = (
    ("meta", "Meta.csv", "meta_record_id_PK_SK"),
    ("pinterest", "Pintrest.csv", "pinterest_record_id_PK_SK"),
    ("google_ads", "Google_ads.csv", "google_ads_record_id_PK_SK"),
    ("flyers", "Flyers.csv", "flyer_record_id_PK_SK"),
    ("radio", "Radio.csv", "radio_record_id_PK_SK"),
    ("tv", "TV.csv", "tv_record_id_PK_SK"),
)


@pytest.fixture(scope="module")
def spark():
    """Connect to Databricks once for the integration tests."""
    from databricks.connect import DatabricksSession

    return DatabricksSession.builder.getOrCreate()


@pytest.fixture(scope="module")
def catalog() -> str:
    """Read the catalog containing the published Media outputs."""
    return os.environ["MMM_CATALOG"]


@pytest.fixture(scope="module")
def bronze_path(catalog: str) -> str:
    """Resolve the Bronze volume path for all six platform files."""
    return os.environ.get(
        "MMM_MEDIA_BRONZE_PATH",
        f"/Volumes/{catalog}/bronze/raw_media",
    ).rstrip("/")


@pytest.mark.parametrize(
    "platform,filename,record_id",
    PLATFORMS,
    ids=[platform for platform, _, _ in PLATFORMS],
)
def test_platform_outputs(
    spark,
    catalog: str,
    bronze_path: str,
    platform: str,
    filename: str,
    record_id: str,
) -> None:
    """Check source coverage, quarantine reasons, and spend reconciliation."""
    bronze = (
        spark.read
        .option("header", True)
        .option("encoding", "windows-1252")
        .option("escape", '"')
        .option("mode", "FAILFAST")
        .csv(f"{bronze_path}/{filename}")
    )

    assert record_id in bronze.columns, f"{platform}: missing Bronze record ID"
    assert bronze.take(1), f"{platform}: empty Bronze input"

    silver = spark.table(f"{catalog}.silver.{platform}_clean")
    quarantine = spark.table(f"{catalog}.silver.{platform}_quarantine")
    gold = spark.table(f"{catalog}.gold.{platform}_weekly_spend")

    # Every quarantined row must have a reason explaining why it was rejected.
    reasons = F.col("quarantine_reasons")
    missing_reasons = quarantine.filter(reasons.isNull() | (F.size(reasons) == 0))
    assert not missing_reasons.take(1), f"{platform}: missing quarantine reasons"

    # Check ID coverage so deduplication and consolidation can change row counts.
    source_ids = clean_common_fields(
        bronze.select(F.col(record_id).alias("source_record_id"))
    )
    output_ids = silver.select("source_record_id").unionByName(
        quarantine.select("source_record_id")
    )

    source_id = F.col("source_record_id")
    has_id = source_id.isNotNull() & (source_id != "")
    missing_ids = source_ids.filter(has_id).join(
        output_ids.filter(has_id),
        on="source_record_id",
        how="left_anti",
    )
    assert not missing_ids.take(1), (
        f"{platform}: Bronze IDs missing from Silver and quarantine outputs"
    )

    # Silver allows zero spend. Published weekly Gold rows must be positive.
    silver_spend = F.col("spend_amount")
    gold_spend = F.col("weekly_spend_cad")
    invalid_silver = silver.filter(silver_spend.isNull() | (silver_spend < 0))
    invalid_gold = gold.filter(gold_spend.isNull() | (gold_spend <= 0))

    assert not invalid_silver.take(1), f"{platform}: invalid Silver spend"
    assert not invalid_gold.take(1), f"{platform}: invalid Gold spend"

    silver_total = silver.agg(F.sum(silver_spend).alias("total_cad")).first().total_cad
    gold_total = gold.agg(F.sum(gold_spend).alias("total_cad")).first().total_cad

    assert silver_total is not None and gold_total is not None, (
        f"{platform}: missing spend totals"
    )
    assert silver_total == gold_total, (
        f"{platform}: Silver CAD {silver_total} differs from Gold CAD {gold_total}"
    )