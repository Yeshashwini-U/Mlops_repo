"""
PURPOSE:
    Determine incremental ingestion actions and maintain
    Bronze ingestion state for each source and ingestion batch.
"""

from dataclasses import dataclass

from utils.logger import get_logger


logger = get_logger("media", "bronze", "incremental_handler")

VALID_BRONZE_STATUSES = {"PENDING", "SUCCESS", "FAILED"}


@dataclass(frozen=True)
class BatchState:
    source_file: str
    bronze_file: str
    checksum: str
    bronze_status: str
    processing_status: str


def decide_action(
    previous: BatchState | None,
    checksum: str,
    destination_verified: bool,
    source_file: str,
    bronze_file: str,
) -> str:
    """Determine whether a file needs Bronze ingestion."""

    if previous is None:
        return "INGEST_NEW"

    if previous.checksum != checksum:
        return "REPROCESS_CHANGED"

    if (
        previous.source_file != source_file
        or previous.bronze_file != bronze_file
    ):
        return "REPROCESS_PATH_CHANGED"

    if previous.bronze_status != "SUCCESS":
        return "RETRY_INCOMPLETE"

    if not destination_verified:
        return "RECOVER_DESTINATION"

    return "SKIP"


def create_state_table(spark, table: str):
    """Create the ingestion state table if it does not exist."""

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {table} (
            source_id STRING NOT NULL,
            batch_key STRING NOT NULL,
            source_file STRING NOT NULL,
            bronze_file STRING NOT NULL,
            checksum STRING NOT NULL,
            bronze_status STRING NOT NULL,
            processing_status STRING NOT NULL,
            updated_at TIMESTAMP NOT NULL,
            message STRING
        )
        USING DELTA
    """)

    logger.info(
        "Ingestion state table ready: %s",
        table,
    )


def read_state(
    spark,
    table: str,
    source_id: str,
) -> dict[str, BatchState]:
    """Retrieve previous ingestion state for a media source."""

    if not spark.catalog.tableExists(table):

        logger.info(
            "No ingestion state table found: %s",
            table,
        )

        return {}

    rows = spark.sql(
        f"""
        SELECT
            batch_key,
            source_file,
            bronze_file,
            checksum,
            bronze_status,
            processing_status
        FROM {table}
        WHERE source_id = :source_id
        """,
        args={"source_id": source_id},
    ).collect()

    state = {}

    for row in rows:

        batch = row["batch_key"]

        if batch in state:
            raise ValueError(
                f"Duplicate state entry for {source_id}/{batch}"
            )

        if row["bronze_status"] not in VALID_BRONZE_STATUSES:
            raise ValueError(
                f"Invalid Bronze status for {source_id}/{batch}"
            )

        state[batch] = BatchState(
            source_file=row["source_file"],
            bronze_file=row["bronze_file"],
            checksum=row["checksum"],
            bronze_status=row["bronze_status"],
            processing_status=row["processing_status"],
        )

    logger.info(
        "Loaded %s ingestion state records for %s",
        len(state),
        source_id,
    )

    return state


def write_state(
    spark,
    table: str,
    source_id: str,
    batch: str,
    source_file: str,
    bronze_file: str,
    checksum: str,
    bronze_status: str,
    message: str = "",
) -> None:
    """Insert or update ingestion state for a source and batch."""

    if bronze_status not in VALID_BRONZE_STATUSES:
        raise ValueError(
            f"Invalid Bronze status: {bronze_status}"
        )

    # Bronze updates do not mark Silver or Gold processing as complete.
    spark.sql(
        f"""
        MERGE INTO {table} AS target
        USING (
            SELECT
                :source_id AS source_id,
                :batch AS batch_key,
                :source_file AS source_file,
                :bronze_file AS bronze_file,
                :checksum AS checksum,
                :status AS bronze_status,
                'PENDING' AS processing_status,
                current_timestamp() AS updated_at,
                :message AS message
        ) AS source

        ON target.source_id = source.source_id
        AND target.batch_key = source.batch_key

        WHEN MATCHED THEN
            UPDATE SET *

        WHEN NOT MATCHED THEN
            INSERT *
        """,
        args={
            "source_id": source_id,
            "batch": batch,
            "source_file": source_file,
            "bronze_file": bronze_file,
            "checksum": checksum,
            "status": bronze_status,
            "message": message[:1000],
        },
    )

    if bronze_status == "FAILED":

        logger.warning(
            "Recorded failed ingestion state for %s batch %s",
            source_id,
            batch,
        )

    else:

        logger.info(
            "State updated for %s batch %s: %s",
            source_id,
            batch,
            bronze_status,
        )