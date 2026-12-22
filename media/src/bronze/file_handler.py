"""
PURPOSE:
    Handle media file discovery, Bronze file publication
    and external CSV table registration.
"""

from dataclasses import dataclass
import re
from uuid import uuid4

from utils.logger import get_logger


logger = get_logger("media", "bronze", "file_handler")


@dataclass(frozen=True)
class SourceFile:
    batch: str
    path: str
    name: str
    size: int


def join_path(root: str, name: str) -> str:
    """Join ADLS paths without duplicate slashes."""

    return f"{root.rstrip('/')}/{name.lstrip('/')}"


def list_source_files(fs, directory: str):
    """List source files in the directory and its subfolders."""
    for entry in fs.ls(directory):
        if entry.isDir():
            yield from list_source_files(fs, entry.path)
        else:
            yield entry


def discover_files(entries, pattern: str) -> dict[str, SourceFile]:
    """Identify one valid CSV file per configured ingestion batch."""

    compiled = re.compile(pattern, re.IGNORECASE)
    files = {}

    for entry in entries:

        if entry.isDir() or not entry.name.lower().endswith(".csv"):
            continue

        match = compiled.fullmatch(entry.name)

        if match is None:
            raise ValueError(
                f"Unexpected source filename: {entry.name}"
            )

        batch = match.group("batch")

        if batch in files:
            raise ValueError(
                f"Multiple source files for batch {batch}"
            )

        if entry.size <= 0:
            raise ValueError(
                f"Empty source file: {entry.name}"
            )

        files[batch] = SourceFile(
            batch,
            entry.path,
            entry.name,
            entry.size,
        )

        logger.info(
            "Discovered batch %s file: %s",
            batch,
            entry.name,
        )

    logger.info(
        "Discovered %s eligible source files",
        len(files),
    )

    return files


def list_entries(fs, directory: str):
    """Return an empty list only when the directory does not exist."""

    try:
        return fs.ls(directory)

    except FileNotFoundError:
        return []

    except Exception as error:

        message = str(error).lower()

        if any(marker in message for marker in (
            "filenotfoundexception",
            "path_not_found",
            "pathnotfound",
        )):
            return []

        raise


def file_info(fs, path: str):
    """Retrieve file metadata if the file exists."""

    directory, name = path.rsplit("/", 1)

    return next(
        (
            entry
            for entry in list_entries(fs, directory)
            if not entry.isDir() and entry.name == name
        ),
        None,
    )


def destination_for(
    config,
    bronze_directory: str,
    batch: str,
) -> str:
    """Build the configured Bronze file path."""

    filename = config["destination_filename"].format(
        batch=batch
    )

    if not re.fullmatch(r"[A-Za-z0-9_-]+\.csv", filename):
        raise ValueError(
            f"Invalid destination filename: {filename}"
        )

    return join_path(bronze_directory, filename)


def validate_destination_directory(
    fs,
    directory: str,
    config,
) -> set[str]:
    """Reject Bronze files that do not follow configured batch naming."""

    pattern = re.compile(
        config["file_pattern"],
        re.IGNORECASE,
    )

    batches = set()

    for entry in list_entries(fs, directory):

        if entry.isDir() or not entry.name.lower().endswith(".csv"):
            continue

        match = pattern.fullmatch(entry.name)

        if match is None:
            raise ValueError(
                f"Unexpected Bronze file: {entry.name}"
            )

        batch = match.group("batch")

        expected_name = destination_for(
            config,
            directory,
            batch,
        ).rsplit("/", 1)[1]

        if entry.name != expected_name:
            raise ValueError(
                f"Incorrect Bronze filename: {entry.name}"
            )

        batches.add(batch)

    logger.info(
        "Bronze directory validated: %s eligible batch files",
        len(batches),
    )

    return batches


def verified_copy(
    fs,
    source: SourceFile,
    destination: str,
    staging: str,
    expected_checksum: str,
    hash_file,
) -> None:
    """Copy, verify and publish a file with failed replacement recovery."""

    token = uuid4().hex

    temp = join_path(staging, f"{token}.tmp")
    backup = join_path(staging, f"{token}.backup")

    fs.mkdirs(destination.rsplit("/", 1)[0])
    fs.mkdirs(staging)

    existing = file_info(fs, destination)

    backup_ready = False
    replacement_started = False
    published = False

    logger.info("Starting Bronze copy: %s", source.name)

    try:

        # Copy the incoming file into staging.
        if not fs.cp(source.path, temp):
            raise RuntimeError(
                f"Staging copy failed: {source.name}"
            )

        if hash_file(temp) != expected_checksum:
            raise ValueError(
                f"Staging checksum mismatch: {source.name}"
            )

        logger.info(
            "Staging checksum verified: %s",
            source.name,
        )

        # Preserve the existing monthly file before replacement.
        if existing is not None:

            previous_checksum = hash_file(destination)

            if not fs.cp(destination, backup):
                raise RuntimeError(
                    f"Backup copy failed: {destination}"
                )

            if hash_file(backup) != previous_checksum:
                raise ValueError(
                    f"Backup checksum mismatch: {destination}"
                )

            backup_ready = True

            logger.info(
                "Previous Bronze file backed up: %s",
                destination,
            )

        replacement_started = True

        if existing is not None and not fs.rm(destination):
            raise RuntimeError(
                f"Unable to replace Bronze file: {destination}"
            )

        # Publish the verified staging file.
        if not fs.cp(temp, destination):
            raise RuntimeError(
                f"Bronze publication failed: {destination}"
            )

        if hash_file(destination) != expected_checksum:
            raise ValueError(
                f"Published checksum mismatch: {destination}"
            )

        published = True

        logger.info(
            "Bronze file published and verified: %s",
            destination,
        )

    except Exception as error:

        logger.error(
            "File copy failed for %s: %s",
            source.name,
            error,
        )

        # Recover the previous version if replacement fails.
        if replacement_started:

            if (
                file_info(fs, destination) is not None
                and not fs.rm(destination)
            ):
                logger.error(
                    "Manual cleanup required: %s",
                    destination,
                )

                raise RuntimeError(
                    f"Unable to clean destination: {destination}"
                ) from error

            if backup_ready:

                if not fs.cp(backup, destination):

                    logger.error(
                        "Manual recovery required using backup: %s",
                        backup,
                    )

                    raise RuntimeError(
                        f"Unable to restore backup: {backup}"
                    ) from error

                if hash_file(destination) != previous_checksum:
                    raise RuntimeError(
                        f"Restored file checksum mismatch; backup: {backup}"
                    ) from error

                logger.warning(
                    "Previous Bronze file restored: %s",
                    destination,
                )

        raise

    finally:

        # Retain a backup after failure for manual recovery.
        cleanup_paths = [temp]

        if published and backup_ready:
            cleanup_paths.append(backup)

        for path in cleanup_paths:

            try:

                if (
                    file_info(fs, path) is not None
                    and not fs.rm(path)
                ):
                    logger.warning(
                        "Could not remove temporary file: %s",
                        path,
                    )

            except Exception as error:

                logger.warning(
                    "Temporary file cleanup failed: %s | %s",
                    path,
                    error,
                )


def register_external_csv(
    spark,
    table: str,
    directory: str,
    options: dict,
):
    """Register the Bronze CSV files as an external table."""

    options_sql = ", ".join(
        f"{key} = '{value.replace(chr(39), chr(39) * 2)}'"
        for key, value in options.items()
    )

    escaped_directory = directory.replace("'", "''")

    logger.info(
        "Registering external CSV table: %s",
        table,
    )

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {table}
        USING CSV
        OPTIONS ({options_sql})
        LOCATION '{escaped_directory}'
    """)

    verify_external_csv(spark, table, directory)


def verify_external_csv(
    spark,
    table: str,
    directory: str,
):
    """Confirm the table type, file format and storage location."""

    catalog, schema, name = table.split(".")

    rows = spark.sql(
        f"""
        SELECT
            table_type,
            data_source_format,
            storage_path
        FROM {catalog}.information_schema.tables
        WHERE table_schema = :schema
          AND table_name = :name
        """,
        args={
            "schema": schema,
            "name": name,
        },
    ).take(2)

    if (
        len(rows) != 1
        or rows[0]["table_type"] != "EXTERNAL"
        or rows[0]["data_source_format"] != "CSV"
        or (rows[0]["storage_path"] or "").rstrip("/")
        != directory.rstrip("/")
    ):
        raise ValueError(
            f"Incorrect external CSV table registration: {table}"
        )

    logger.info(
        "External CSV table verified: %s",
        table,
    )