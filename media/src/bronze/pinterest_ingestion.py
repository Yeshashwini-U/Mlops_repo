"""
PURPOSE:
    Ingest the latest Pinterest CSV into Bronze ADLS storage
    and register it as an External CSV Table.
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
TASK = "ingest_pinterest"


def get_latest_csv(dbutils, source_path: str):
    """Identify the latest CSV using its modification timestamp."""

    files = dbutils.fs.ls(source_path)

    csv_files = [
        file for file in files
        if not file.isDir() and file.name.lower().endswith(".csv")
    ]

    if not csv_files:
        raise FileNotFoundError(f"No CSV files found in {source_path}")

    latest_file = max(
        csv_files,
        key=lambda file: (file.modificationTime, file.name),
    )

    if latest_file.size <= 0:
        raise ValueError(f"Latest source file is empty: {latest_file.name}")

    return latest_file


def get_file_info(dbutils, path):
    return next(
        (
            file for file in dbutils.fs.ls(os.path.dirname(path))
            if file.name == os.path.basename(path) and not file.isDir()
        ),
        None,
    )


def copy_latest_file(dbutils, source_file, destination_path: str):
    """Copy and verify the latest CSV before publishing."""

    destination_dir = os.path.dirname(destination_path)
    dbutils.fs.mkdirs(destination_dir)

    temporary_path = f"{destination_dir}/_{uuid4().hex}.tmp"

    try:
        if not dbutils.fs.cp(source_file.path, temporary_path):
            raise RuntimeError("Source file copy failed.")

        copied_file = get_file_info(dbutils, temporary_path)

        if copied_file is None or copied_file.size != source_file.size:
            raise ValueError("Copied file size mismatch.")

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


def run_pinterest_bronze(
    dbutils,
    source_path: str,
    destination_path: str,
    *,
    bronze_table: str,
    audit_table: str | None = None,
) -> None:

    logger = get_logger(PIPELINE, LAYER, TASK)
    logger.info("Starting Pinterest Bronze ingestion")

    spark = None

    try:
        spark = SparkSession.builder.appName(
            "Media Bronze - Pinterest"
        ).getOrCreate()

        latest_file = get_latest_csv(dbutils, source_path)

        modified_at = datetime.fromtimestamp(
            latest_file.modificationTime / 1000,
            tz=timezone.utc,
        ).isoformat()

        logger.info("Latest source file: %s", latest_file.name)
        logger.info("Last modified timestamp: %s", modified_at)
        logger.info("Source file size: %s bytes", latest_file.size)

        copy_latest_file(dbutils, latest_file, destination_path)

        # Register the External CSV Table.
        spark.sql(f"""
            CREATE TABLE IF NOT EXISTS {bronze_table}
            USING CSV
            OPTIONS (
                header = 'true',
                inferSchema = 'false',
                encoding = 'windows-1252',
                escape = '"',
                mode = 'FAILFAST',
                enforceSchema = 'false'
            )
            LOCATION '{os.path.dirname(destination_path)}'
        """)

        message = (
            f"Pinterest ingestion completed successfully. "
            f"Source file: {latest_file.name}; "
            f"Modified at: {modified_at}; "
            f"File size: {latest_file.size} bytes; "
            f"Destination: {destination_path}"
        )

        logger.info("%s", message)

        if audit_table:
            write_audit(
                spark, audit_table, PIPELINE, LAYER,
                TASK, "SUCCESS", None, message,
            )

    except Exception as error:
        logger.exception("Pinterest Bronze ingestion failed")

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
        description="Ingest latest Pinterest CSV from ADLS."
    )

    parser.add_argument("source_path")
    parser.add_argument("--destination-path", required=True)
    parser.add_argument("--bronze-table", required=True)
    parser.add_argument("--audit-table")

    args = parser.parse_args()

    run_pinterest_bronze(
        WorkspaceClient().dbutils,
        args.source_path,
        args.destination_path,
        bronze_table=args.bronze_table,
        audit_table=args.audit_table,
    )


if __name__ == "__main__":
    main()