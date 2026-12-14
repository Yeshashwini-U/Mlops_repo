"""Maintain file-level processing state for incremental ingestion.

Purpose
    Track incoming media files and their processing status to support
    incremental loading and safe retries.

Operations
    1. Create the ingestion state control table if it does not exist.
    2. Retrieve existing file checksums and processing status.
    3. Identify pending files for incremental processing.
    4. Register new or modified files as PENDING.
    5. Mark files as SUCCESS after successful Gold processing.
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def create_ingestion_state_table(
    spark: SparkSession,
    table_name: str,
) -> None:
    """Create the Delta control table if it does not exist."""

    spark.sql(
        """
        CREATE TABLE IF NOT EXISTS IDENTIFIER(:table_name) (
            source_platform STRING NOT NULL,
            source_file STRING NOT NULL,
            fiscal_year INT NOT NULL,
            checksum STRING NOT NULL,
            status STRING NOT NULL,
            updated_at TIMESTAMP NOT NULL
        )
        USING DELTA
        """,
        args={"table_name": table_name},
    )


def get_ingestion_state(
    spark: SparkSession,
    table_name: str,
    platform: str,
) -> dict:
    """Retrieve the current ingestion state for a media platform."""

    records = (
        spark.table(table_name)
        .filter(F.col("source_platform") == platform)
        .collect()
    )

    return {
        row["fiscal_year"]: {
            "source_file": row["source_file"],
            "checksum": row["checksum"],
            "status": row["status"],
        }
        for row in records
    }


def get_pending_files(
    spark: SparkSession,
    table_name: str,
    platform: str,
) -> list:
    """Retrieve files that have not completed incremental processing."""
    # Gold reads this list in fiscal-year order so retries stay stable.

    return (
        spark.table(table_name)
        .filter(
            (F.col("source_platform") == platform)
            & (F.col("status") == "PENDING")
        )
        .orderBy("fiscal_year")
        .collect()
    )


def mark_pending(
    spark: SparkSession,
    table_name: str,
    platform: str,
    source_file: str,
    fiscal_year: int,
    checksum: str,
) -> None:
    """Register a new or modified yearly file as pending."""

    spark.sql(
        """
        MERGE INTO IDENTIFIER(:table_name) AS target
        USING (
            SELECT
                :platform AS source_platform,
                :source_file AS source_file,
                CAST(:fiscal_year AS INT) AS fiscal_year,
                :checksum AS checksum,
                'PENDING' AS status,
                current_timestamp() AS updated_at
        ) AS source

        ON target.source_platform = source.source_platform
        AND target.fiscal_year = source.fiscal_year

        WHEN MATCHED THEN UPDATE SET
            target.source_file = source.source_file,
            target.checksum = source.checksum,
            target.status = source.status,
            target.updated_at = source.updated_at

        WHEN NOT MATCHED THEN INSERT (
            source_platform,
            source_file,
            fiscal_year,
            checksum,
            status,
            updated_at
        )
        VALUES (
            source.source_platform,
            source.source_file,
            source.fiscal_year,
            source.checksum,
            source.status,
            source.updated_at
        )
        """,
        args={
            "table_name": table_name,
            "platform": platform,
            "source_file": source_file,
            "fiscal_year": fiscal_year,
            "checksum": checksum,
        },
    )


def mark_success(
    spark: SparkSession,
    table_name: str,
    platform: str,
    source_file: str,
    fiscal_year: int,
    checksum: str,
) -> None:
    """Mark the processed file as successful after Gold processing."""

    spark.sql(
        """
        UPDATE IDENTIFIER(:table_name)
        SET
            status = 'SUCCESS',
            updated_at = current_timestamp()

        WHERE source_platform = :platform
          AND source_file = :source_file
          AND fiscal_year = :fiscal_year
          AND checksum = :checksum
          AND status = 'PENDING'
        """,
        args={
            "table_name": table_name,
            "platform": platform,
            "source_file": source_file,
            "fiscal_year": fiscal_year,
            "checksum": checksum,
        },
    )

    state = get_ingestion_state(spark, table_name, platform)
    current = state.get(fiscal_year)

    if (
        current is None
        or current["source_file"] != source_file
        or current["checksum"] != checksum
        or current["status"] != "SUCCESS"
    ):
        raise RuntimeError(
            f"Could not confirm successful ingestion for "
            f"{platform}, FY{fiscal_year}: {source_file}"
        )