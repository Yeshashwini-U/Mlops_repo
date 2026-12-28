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
    inferred: bool = False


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


def validate_readable_path(path: str) -> None:
    """Reject paths that Spark would treat as globs or hidden files."""

    if re.search(r"[\[\]{}*?]", path):
        raise ValueError(
            f"Unsupported wildcard characters in source path: {path}"
        )

    name = re.split(r"[/\\]", path)[-1]

    if name.startswith(("_", ".")):
        raise ValueError(
            f"Spark cannot read hidden source files: {path}"
        )


def infer_batch_from_content(
    spark,
    source_id: str,
    path: str,
) -> str:
    """Derive the YYYY_MM batch key from the dates inside a media CSV."""

    from importlib import import_module

    from pyspark.sql import functions as F

    from media.src.silver.common.column_standardization import (
        standardize_columns,
    )
    from media.src.silver.common.common_cleaning import (
        clean_common_fields,
        read_media_csv,
    )
    from media.src.silver.common.value_standardization import (
        standardize_values,
    )

    if not re.fullmatch(r"[a-z_]+", source_id):
        raise ValueError(
            f"Cannot infer batch for source: {source_id}"
        )

    validate_readable_path(path)

    module_name = f"media.src.silver.media_transformation.{source_id}"

    try:
        module = import_module(module_name)
    except ModuleNotFoundError as error:
        if error.name != module_name:
            raise
        raise ValueError(
            f"Cannot infer batch for source: {source_id}"
        ) from error

    raw = read_media_csv(
        spark,
        path,
        getattr(module, f"{source_id.upper()}_COLUMNS"),
        platform=module.PLATFORM,
    )

    # Reuse the Silver date rules so the inferred month matches Silver.
    policy = "spark.sql.legacy.timeParserPolicy"
    previous_policy = spark.conf.get(policy, None)
    spark.conf.set(policy, "CORRECTED")

    try:

        parsed = standardize_values(
            standardize_columns(
                clean_common_fields(raw),
                module.PLATFORM,
            )
        ).select("spend_date", "date_status")

        month = F.date_format("spend_date", "yyyy_MM")
        valid_month = F.when(F.col("date_status") == "valid", month)

        summary = parsed.agg(
            F.min(valid_month).alias("first"),
            F.max(valid_month).alias("last"),
            F.max(month).alias("parsed"),
        ).first()

    finally:

        if previous_policy is None:
            spark.conf.unset(policy)
        else:
            spark.conf.set(policy, previous_policy)

    # Only dates Silver accepts can define the batch. An out-of-range month
    # would otherwise block Silver for every pending batch of this source.
    first, last = summary["first"], summary["last"]

    if first is None and summary["parsed"] is not None:
        raise ValueError(
            "All parseable dates fall outside the configured fiscal years: "
            f"{path}"
        )

    if first is None:
        raise ValueError(
            f"No parseable dates found to infer the batch: {path}"
        )

    if first != last:
        raise ValueError(
            f"Source file spans multiple months ({first} to {last}): {path}"
        )

    logger.info(
        "Inferred batch %s from file contents: %s",
        first,
        path,
    )

    return first


def discover_files(
    entries,
    pattern: str,
    infer_batch=None,
) -> dict[str, SourceFile]:
    """Identify one valid CSV per month and verify filename/content agreement.

    A configured filename is the primary batch identifier, but its contents
    are still checked to prevent a misleading filename from misrouting data.
    Nonstandard filenames use the content-derived month as a fallback.
    """

    compiled = re.compile(pattern, re.IGNORECASE)
    files = {}

    for entry in entries:

        if entry.isDir() or not entry.name.lower().endswith(".csv"):
            continue

        if entry.size <= 0:
            raise ValueError(f"Empty source file: {entry.name}")

        match = compiled.fullmatch(entry.name)
        filename_batch = match.group("batch") if match else None

        if filename_batch is not None and not re.fullmatch(
            r"[0-9]{4}_(?:0[1-9]|1[0-2])", filename_batch
        ):
            raise ValueError(
                f"Invalid reporting month in filename {entry.name}: "
                f"{filename_batch}"
            )

        if infer_batch is None:
            if filename_batch is None:
                raise ValueError(
                    f"Unexpected source filename: {entry.name}"
                )
            # Kept for callers that only need filename discovery. The
            # production ingestion runner always supplies content validation.
            batch = filename_batch
        else:
            content_batch = infer_batch(entry)

            if not isinstance(content_batch, str) or not re.fullmatch(
                r"[0-9]{4}_(?:0[1-9]|1[0-2])", content_batch
            ):
                raise ValueError(
                    f"Invalid reporting month inferred from {entry.name}: "
                    f"{content_batch!r}"
                )

            if filename_batch is not None and filename_batch != content_batch:
                raise ValueError(
                    f"Filename/content batch mismatch for {entry.name}: "
                    f"filename says {filename_batch}, content says "
                    f"{content_batch}"
                )

            batch = filename_batch or content_batch

        if batch in files:
            raise ValueError(
                f"Multiple source files for batch {batch}: "
                f"{files[batch].path}, {entry.path}"
            )

        inferred = filename_batch is None
        files[batch] = SourceFile(
            batch=batch,
            path=entry.path,
            name=entry.name,
            size=entry.size,
            inferred=inferred,
        )

        logger.info(
            "Discovered batch %s from %s: %s",
            batch,
            "file contents" if inferred else "verified filename",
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