"""
PURPOSE:
    Identify the latest Flyers CSV file from ADLS Gen2
    and ingest it into the Unity Catalog managed Bronze volume.

INPUT:
    ADLS Gen2 Flyers source directory.

OUTPUT:
    Latest Flyers CSV in the managed Bronze volume.

OPERATIONS:
    1. List available CSV files.
    2. Identify the latest file using its modification timestamp.
    3. Validate source file size.
    4. Copy the file into a temporary destination.
    5. Verify file size and publish to the final destination.
    6. Maintain execution logs and optional audit records.
"""

import argparse
import os
from datetime import datetime, timezone
from uuid import uuid4

from databricks.sdk import WorkspaceClient
from pyspark.sql import SparkSession

from utils.audit import write_audit
from utils.logger import get_logger


PIPELINE = "media"
LAYER = "bronze"
TASK = "ingest_flyers"


def get_latest_csv(dbutils, source_path: str):
    """Identify the latest CSV using its modification timestamp."""

    files = dbutils.fs.ls(source_path)

    # Ignore directories and non-CSV objects in the source folder.
    csv_files = [
        file
        for file in files
        if not file.isDir()
        and file.name.lower().endswith(".csv")
    ]

    if not csv_files:
        raise FileNotFoundError(
            f"No CSV files found in {source_path}"
        )

    # Prefer the newest file and use the name only to break timestamp ties.
    latest_file = max(
        csv_files,
        key=lambda file: (file.modificationTime, file.name),
    )

    if latest_file.size <= 0:
        raise ValueError(
            f"Latest source file is empty: {latest_file.name}"
        )

    return latest_file


def copy_latest_file(
    dbutils,
    source_file,
    destination_path: str,
) -> None:
    """Copy and verify the latest CSV before publishing."""

    destination_dir = os.path.dirname(destination_path)

    dbutils.fs.mkdirs(destination_dir)

    temporary_path = (
        f"{destination_path}.{uuid4().hex}.tmp"
    )

    try:
        # Copy the source without parsing or modifying the CSV.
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

        # Replace the existing Bronze file only after verification.
        os.replace(temporary_path, destination_path)

        # Verify the final published file.
        if os.path.getsize(destination_path) != source_file.size:
            raise ValueError(
                "Final destination file size mismatch."
            )

    finally:
        # Remove temporary files if ingestion fails.
        if os.path.exists(temporary_path):
            os.remove(temporary_path)


def run_flyers_bronze(
    dbutils,
    source_path: str,
    destination_path: str,
    *,
    audit_table: str | None = None,
) -> None:
    """Ingest the latest Flyers CSV and record the outcome."""

    logger = get_logger(PIPELINE, LAYER, TASK)

    logger.info("Starting Flyers Bronze ingestion")

    spark = None

    try:
        if audit_table:
            spark = (
                SparkSession.builder
                .appName("Media Bronze - Flyers")
                .getOrCreate()
            )

        latest_file = get_latest_csv(
            dbutils,
            source_path,
        )

        modified_at = datetime.fromtimestamp(
            latest_file.modificationTime / 1000,
            tz=timezone.utc,
        ).isoformat()

        logger.info(
            "Latest source file: %s",
            latest_file.name,
        )

        logger.info(
            "Last modified timestamp: %s",
            modified_at,
        )

        logger.info(
            "Source file size: %s bytes",
            latest_file.size,
        )

        copy_latest_file(
            dbutils,
            latest_file,
            destination_path,
        )

        message = (
            f"Flyers ingestion completed successfully. "
            f"Source file: {latest_file.name}; "
            f"Modified at: {modified_at}; "
            f"File size: {latest_file.size} bytes; "
            f"Destination: {destination_path}"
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

        logger.exception("Flyers Bronze ingestion failed")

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
    """Retrieve job parameters and execute Flyers ingestion."""

    parser = argparse.ArgumentParser(
        description="Ingest latest Flyers CSV from ADLS."
    )

    parser.add_argument(
        "source_path",
        help="ADLS Gen2 source directory.",
    )

    parser.add_argument(
        "--destination-path",
        required=True,
        help="Destination CSV path in the managed volume.",
    )

    parser.add_argument(
        "--audit-table",
        help="Optional Delta audit table name.",
    )

    args = parser.parse_args()

    dbutils = WorkspaceClient().dbutils

    run_flyers_bronze(
        dbutils,
        args.source_path,
        args.destination_path,
        audit_table=args.audit_table,
    )


if __name__ == "__main__":
    main()