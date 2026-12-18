"""
PURPOSE:
    Incrementally ingest Google Ads yearly CSV files into
    persistent Bronze ADLS storage and register an External CSV Table.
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


def get_yearly_files(dbutils, source_path: str):
    """Identify Google Ads CSV files by fiscal year."""

    yearly_files = {}

    for file in dbutils.fs.ls(source_path):

        if file.isDir() or not file.name.lower().endswith(".csv"):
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
            raise ValueError(f"Source file is empty: {file.name}")

        yearly_files[fiscal_year] = file

    return yearly_files


def get_file_info(dbutils, path):
    return next(
        (
            file for file in dbutils.fs.ls(os.path.dirname(path))
            if file.name == os.path.basename(path) and not file.isDir()
        ),
        None,
    )


def copy_pending_file(
    spark, dbutils, source_file, destination_path, expected_checksum
):
    """Copy and verify the original CSV before publishing to Bronze."""

    dbutils.fs.mkdirs(os.path.dirname(destination_path))

    temporary_path = f"{destination_path}.{uuid4().hex}.tmp"

    try:
        if not dbutils.fs.cp(source_file.path, temporary_path):
            raise RuntimeError("Source file copy failed.")

        copied_file = get_file_info(dbutils, temporary_path)

        if copied_file is None or copied_file.size != source_file.size:
            raise ValueError("Copied file size mismatch.")

        if calculate_file_hash(spark, temporary_path) != expected_checksum:
            raise ValueError(f"Checksum mismatch for {source_file.name}")

        if get_file_info(dbutils, destination_path) is not None:
            if not dbutils.fs.rm(destination_path):
                raise RuntimeError("Unable to remove previous Bronze CSV.")

        if not dbutils.fs.mv(temporary_path, destination_path):
            raise RuntimeError("Unable to publish Bronze CSV.")

        final_file = get_file_info(dbutils, destination_path)

        if final_file is None or final_file.size != source_file.size:
            raise ValueError("Final destination file size mismatch.")

    finally:
        if get_file_info(dbutils, temporary_path) is not None:
            dbutils.fs.rm(temporary_path)


def run_google_ads_bronze(
    dbutils,
    source_path: str,
    destination_path: str,
    *,
    bronze_table: str,
    state_table: str,
    audit_table: str | None = None,
) -> None:

    logger = get_logger(PIPELINE, LAYER, TASK)
    logger.info("Starting Google Ads incremental Bronze ingestion")

    spark = None

    try:
        spark = SparkSession.builder.appName(
            "Media Bronze - Google Ads"
        ).getOrCreate()

        create_ingestion_state_table(spark, state_table)

        previous_state = get_ingestion_state(
            spark, state_table, PLATFORM
        )

        yearly_files = get_yearly_files(dbutils, source_path)

        if not yearly_files and not previous_state:
            raise FileNotFoundError(
                f"No Google Ads source files found in {source_path}"
            )

        bronze_directory = os.path.dirname(destination_path)
        dbutils.fs.mkdirs(bronze_directory)

        # Ensure previously registered files remain recoverable.
        for fiscal_year, state in previous_state.items():

            bronze_file_path = os.path.join(
                bronze_directory,
                f"Google_ads_FY{fiscal_year}.csv",
            )

            if fiscal_year not in yearly_files and (
                state["status"] == "PENDING"
                or get_file_info(dbutils, bronze_file_path) is None
            ):
                raise FileNotFoundError(
                    f"Required source file missing for FY{fiscal_year}"
                )

        ingested_files = []
        skipped_files = []

        for fiscal_year, source_file in sorted(yearly_files.items()):

            current_checksum = calculate_file_hash(
                spark, source_file.path
            )

            existing_state = previous_state.get(fiscal_year)

            bronze_file_path = os.path.join(
                bronze_directory,
                f"Google_ads_FY{fiscal_year}.csv",
            )

            bronze_file = get_file_info(dbutils, bronze_file_path)

            # Skip unchanged, successful files already present in Bronze.
            if (
                existing_state is not None
                and existing_state["source_file"] == source_file.path
                and existing_state["checksum"] == current_checksum
                and existing_state["status"] == "SUCCESS"
                and bronze_file is not None
                and bronze_file.size == source_file.size
            ):
                logger.info(
                    "Skipping previously processed file: %s",
                    source_file.name,
                )

                skipped_files.append(source_file.name)
                continue

            logger.info(
                "Processing new, modified, pending or missing file: %s",
                source_file.name,
            )

            copy_pending_file(
                spark,
                dbutils,
                source_file,
                bronze_file_path,
                current_checksum,
            )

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
                "Successfully ingested FY%s at %s",
                fiscal_year,
                bronze_file_path,
            )

        # Register the persistent Bronze External CSV Table.
        spark.sql(f"""
            CREATE TABLE IF NOT EXISTS {bronze_table}
            USING CSV
            OPTIONS (
                header = 'true',
                inferSchema = 'false',
                encoding = 'windows-1252',
                escape = '"',
                mode = 'FAILFAST',
                enforceSchema = 'false',
                pathGlobFilter = '*.csv'
            )
            LOCATION '{bronze_directory}'
        """)

        if not ingested_files:
            message = (
                "No new, modified, pending or missing Google Ads files. "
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
                spark, audit_table, PIPELINE, LAYER,
                TASK, "SUCCESS", None, message,
            )

    except Exception as error:
        logger.exception("Google Ads Bronze ingestion failed")

        if audit_table and spark is not None:
            try:
                write_audit(
                    spark, audit_table, PIPELINE, LAYER,
                    TASK, "FAILED", None, str(error),
                )
            except Exception:
                logger.exception("Could not write the failure audit")

        raise

    finally:
        if spark is not None:
            spark.stop()


def main() -> None:

    parser = argparse.ArgumentParser(
        description="Incrementally ingest Google Ads CSV files from ADLS."
    )

    parser.add_argument("source_path")
    parser.add_argument("--destination-path", required=True)
    parser.add_argument("--bronze-table", required=True)
    parser.add_argument("--state-table", required=True)
    parser.add_argument("--audit-table")

    args = parser.parse_args()

    run_google_ads_bronze(
        WorkspaceClient().dbutils,
        args.source_path,
        args.destination_path,
        bronze_table=args.bronze_table,
        state_table=args.state_table,
        audit_table=args.audit_table,
    )


if __name__ == "__main__":
    main()
