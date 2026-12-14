"""
PURPOSE:
    Incrementally ingest new or modified Google Ads yearly CSV files
    from ADLS Gen2 into the Unity Catalog managed Bronze volume.

INPUT:
    ADLS Gen2 Google Ads source directory.
    Media ingestion state control table.

OUTPUT:
    Pending Google Ads CSV files in the managed Bronze volume.

OPERATIONS:
    1. Identify available yearly CSV files.
    2. Generate SHA-256 checksums.
    3. Compare checksums against the ingestion state table.
    4. Skip previously processed unchanged files.
    5. Copy and verify new, modified or pending files.
    6. Register files as PENDING for downstream processing.
    7. Maintain execution logs and audit records.
"""

import argparse
import os
import re
from uuid import uuid4

from databricks.sdk import WorkspaceClient
from pyspark.sql import SparkSession

from utils.audit import write_audit
from utils.logger import get_logger
from utils.hashing import calculate_file_hash
from utils.ingestion_tracker import (
    create_ingestion_state_table,
    get_ingestion_state,
    mark_pending,
)


PIPELINE = "media"
LAYER = "bronze"
TASK = "ingest_google_ads"
PLATFORM = "Google Ads"

FILE_PATTERN = re.compile(
    r"Google_ads_FY(\d{4})\.csv",
    re.IGNORECASE,
)


def get_yearly_files(dbutils, source_path: str) -> dict:
    """Identify Google Ads CSV files by fiscal year."""

    files = dbutils.fs.ls(source_path)
    yearly_files = {}

    # Keep one yearly CSV and reject names that do not match the fiscal pattern.
    for file in files:

        if file.isDir():
            continue

        if not file.name.lower().endswith(".csv"):
            continue

        match = FILE_PATTERN.fullmatch(file.name)

        if match is None:
            raise ValueError(
                f"Unexpected Google Ads filename: {file.name}. "
                "Expected Google_ads_FY2024.csv format."
            )

        fiscal_year = int(match.group(1))

        if fiscal_year in yearly_files:
            raise ValueError(
                f"Multiple Google Ads files found for FY{fiscal_year}"
            )

        if file.size <= 0:
            raise ValueError(
                f"Source file is empty: {file.name}"
            )

        yearly_files[fiscal_year] = file

    return yearly_files


def copy_pending_file(
    spark,
    dbutils,
    source_file,
    destination_path: str,
    expected_checksum: str,
) -> None:
    """Copy and verify a pending source file before publishing."""

    destination_dir = os.path.dirname(destination_path)

    dbutils.fs.mkdirs(destination_dir)

    temporary_path = (
        f"{destination_path}.{uuid4().hex}.tmp"
    )

    try:
        # Copy the original CSV without modifying its contents.
        copied = dbutils.fs.cp(
            source_file.path,
            temporary_path,
        )

        if not copied:
            raise RuntimeError("Source file copy failed.")

        # Verify the copied file size.
        copied_size = os.path.getsize(temporary_path)

        if copied_size != source_file.size:
            raise ValueError(
                f"File size mismatch. "
                f"Source: {source_file.size} bytes, "
                f"Destination: {copied_size} bytes."
            )

        # Verify the copied file checksum.
        copied_checksum = calculate_file_hash(
            spark,
            temporary_path,
        )

        if copied_checksum != expected_checksum:
            raise ValueError(
                f"Checksum mismatch for {source_file.name}"
            )

        # Publish the verified CSV to the staging directory.
        os.replace(
            temporary_path,
            destination_path,
        )

    finally:

        if os.path.exists(temporary_path):
            os.remove(temporary_path)


def run_google_ads_bronze(
    dbutils,
    source_path: str,
    destination_path: str,
    *,
    state_table: str,
    audit_table: str | None = None,
) -> None:
    """Ingest only new, modified or pending Google Ads files."""

    logger = get_logger(PIPELINE, LAYER, TASK)

    logger.info("Starting Google Ads incremental Bronze ingestion")

    spark = None

    try:
        spark = (
            SparkSession.builder
            .appName("Media Bronze - Google Ads")
            .getOrCreate()
        )

        # Initialize the ingestion state control table.
        create_ingestion_state_table(
            spark,
            state_table,
        )

        # Retrieve previously registered Google Ads files.
        previous_state = get_ingestion_state(
            spark,
            state_table,
            PLATFORM,
        )

        # Identify yearly CSV files in source ADLS.
        yearly_files = get_yearly_files(
            dbutils,
            source_path,
        )

        if not yearly_files and not previous_state:
            raise FileNotFoundError(
                f"No Google Ads source files found in {source_path}"
            )

        # Ensure previously pending files remain recoverable.
        for fiscal_year, state in previous_state.items():

            if (
                state["status"] == "PENDING"
                and fiscal_year not in yearly_files
            ):
                raise FileNotFoundError(
                    f"Pending source file missing for FY{fiscal_year}"
                )

        # Maintain a separate staging directory for Google Ads.
        staging_directory = os.path.join(
            os.path.dirname(destination_path),
            "google_ads_pending",
        )

        ingested_files = []
        skipped_files = []

        for fiscal_year, source_file in sorted(yearly_files.items()):

            current_checksum = calculate_file_hash(
                spark,
                source_file.path,
            )

            existing_state = previous_state.get(fiscal_year)

            # Skip unchanged files that completed processing.
            if (
                existing_state is not None
                and existing_state["source_file"] == source_file.path
                and existing_state["checksum"] == current_checksum
                and existing_state["status"] == "SUCCESS"
            ):

                logger.info(
                    "Skipping previously processed file: %s",
                    source_file.name,
                )

                skipped_files.append(source_file.name)
                continue

            logger.info(
                "Processing new, modified or pending file: %s",
                source_file.name,
            )

            staged_path = os.path.join(
                staging_directory,
                f"Google_ads_FY{fiscal_year}.csv",
            )

            # Copy and verify the pending file in Bronze.
            copy_pending_file(
                spark,
                dbutils,
                source_file,
                staged_path,
                current_checksum,
            )

            # Register the file for downstream processing.
            mark_pending(
                spark,
                state_table,
                PLATFORM,
                source_file.path,
                fiscal_year,
                current_checksum,
            )

            ingested_files.append(source_file.name)

            logger.info(
                "Successfully staged FY%s at %s",
                fiscal_year,
                staged_path,
            )

        if not ingested_files:

            message = (
                "No new or modified Google Ads files. "
                "Incremental ingestion skipped."
            )

        else:

            message = (
                f"Google Ads incremental ingestion completed. "
                f"Ingested files: {ingested_files}; "
                f"Skipped files: {skipped_files}"
            )

        logger.info("%s", message)

        if audit_table:

            write_audit(
                spark,
                audit_table,
                PIPELINE,
                LAYER,
                TASK,
                "SUCCESS",
                None,
                message,
            )

    except Exception as error:

        logger.exception("Google Ads Bronze ingestion failed")

        if audit_table and spark is not None:

            try:

                write_audit(
                    spark,
                    audit_table,
                    PIPELINE,
                    LAYER,
                    TASK,
                    "FAILED",
                    None,
                    str(error),
                )

            except Exception:

                logger.exception(
                    "Could not write the failure audit"
                )

        raise

    finally:

        if spark is not None:
            spark.stop()


def main() -> None:
    """Retrieve job parameters and execute incremental ingestion."""

    parser = argparse.ArgumentParser(
        description="Incrementally ingest Google Ads CSV files from ADLS."
    )

    parser.add_argument(
        "source_path",
        help="ADLS Gen2 Google Ads source directory.",
    )

    parser.add_argument(
        "--destination-path",
        required=True,
        help="Existing destination CSV path in the managed volume.",
    )

    parser.add_argument(
        "--state-table",
        required=True,
        help="Fully qualified ingestion state control table.",
    )

    parser.add_argument(
        "--audit-table",
        help="Optional Delta audit table name.",
    )

    args = parser.parse_args()

    dbutils = WorkspaceClient().dbutils

    run_google_ads_bronze(
        dbutils,
        args.source_path,
        args.destination_path,
        state_table=args.state_table,
        audit_table=args.audit_table,
    )


if __name__ == "__main__":
    main()