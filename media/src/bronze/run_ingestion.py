"""
PURPOSE:
    Run metadata-driven monthly incremental Bronze ingestion
    for one media source using common ingestion handlers.
"""

import argparse
import re
from pathlib import Path
from urllib.parse import urlparse
from media.src.bronze import file_handler

import yaml

from media.src.bronze.file_handler import (
    destination_for,
    discover_files,
    file_info,
    infer_batch_from_content,
    join_path,
    list_source_files,
    register_external_csv,
    validate_destination_directory,
    verified_copy,
    verify_external_csv,
)

from media.src.bronze.incremental_handler import (
    create_state_table,
    decide_action,
    read_state,
    write_state,
)

from utils.logger import get_logger


DEFAULT_CONFIG = (
    Path(file_handler.__file__).resolve().parents[3]
    / "config"
    / "ingestion.yml"
)

def load_config(path: Path, source_id: str):
    """Load the selected media source configuration."""

    with path.open(encoding="utf-8") as file:
        document = yaml.safe_load(file)

    sources = document["sources"]
    config = sources.get(source_id)

    if not config or not config.get("enabled"):
        raise ValueError(
            f"Unknown or disabled source: {source_id}"
        )

    required = (
        "source_folder",
        "bronze_folder",
        "bronze_table",
        "file_pattern",
        "destination_filename",
        "batch_type",
        "ingestion_mode",
    )

    if any(not config.get(key) for key in required):
        raise ValueError(
            f"Incomplete configuration: {source_id}"
        )

    if (config["batch_type"], config["ingestion_mode"]) != (
        "monthly", "incremental"
    ):
        raise ValueError(
            "Only incremental monthly files are supported"
        )

    if any(
        not re.fullmatch(r"[A-Za-z0-9_ -]+", config[key])
        for key in ("source_folder", "bronze_folder")
    ):
        raise ValueError("Invalid source or Bronze folder")

    if not re.fullmatch(
        r"[A-Za-z_][A-Za-z0-9_]*",
        config["bronze_table"],
    ):
        raise ValueError("Invalid Bronze table name")

    if "batch" not in re.compile(config["file_pattern"]).groupindex:
        raise ValueError(
            "File pattern requires a named batch group"
        )

    for other_id, other in sources.items():

        if other_id != source_id and other.get("enabled") and (
            other.get("bronze_folder") == config["bronze_folder"]
            or other.get("bronze_table") == config["bronze_table"]
        ):
            raise ValueError(
                "Enabled sources cannot share a Bronze destination"
            )

    options = document["csv_options"]

    allowed_options = {
        "header",
        "inferSchema",
        "encoding",
        "escape",
        "mode",
        "enforceSchema",
        "pathGlobFilter",
    }

    if set(options) != allowed_options or any(
        not isinstance(v, str)
        for v in options.values()
    ):
        raise ValueError("Invalid CSV options")

    return config, options


def parse_arguments(argv=None):
    """Read Databricks workflow parameters."""

    parser = argparse.ArgumentParser(description=__doc__)

    parser.add_argument("--source", required=True)
    parser.add_argument("--media-source-path", required=True)
    parser.add_argument("--bronze-adls-path", required=True)
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--bronze-schema", default="bronze_preview")
    parser.add_argument("--state-table", required=True)
    parser.add_argument("--audit-table")
    parser.add_argument("--config", type=Path, default=DEFAULT_CONFIG)
    parser.add_argument("--apply", action="store_true")

    return parser.parse_args(argv)


def _process_source(spark, fs, args, hash_file, logger):
    """Coordinate monthly incremental Bronze ingestion."""

    config, csv_options = load_config(
        args.config,
        args.source,
    )

    logger.info(
        "Configuration loaded for %s",
        args.source,
    )

    source_dir = join_path(
        args.media_source_path,
        config["source_folder"],
    )

    bronze_dir = join_path(
        args.bronze_adls_path,
        config["bronze_folder"],
    )

    staging = join_path(
        args.bronze_adls_path,
        "_staging/" + config["bronze_folder"],
    )

    table = (
        f"{args.catalog}.{args.bronze_schema}."
        f"{config['bronze_table']}"
    )

    if (
        source_dir == bronze_dir
        or source_dir.startswith(bronze_dir + "/")
        or bronze_dir.startswith(source_dir + "/")
    ):
        raise ValueError(
            "Source and Bronze directories must be separate"
        )

    # Retrieve previous ingestion state.
    previous = read_state(
        spark,
        args.state_table,
        args.source,
    )

    # Identify all available monthly CSV files. Files outside the naming
    # pattern take their batch from the dates they contain.
    files = discover_files(
        list_source_files(fs, source_dir),
        config["file_pattern"],
        infer_batch=lambda entry: infer_batch_from_content(
            spark,
            args.source,
            entry.path,
        ),
    )

    # Prevent annual and monthly batch keys from being mixed.
    invalid_batches = sorted(
        batch
        for batch in previous.keys() | files.keys()
        if not re.fullmatch(
            r"[0-9]{4}_(?:0[1-9]|1[0-2])",
            batch,
        )
    )

    if invalid_batches:
        raise ValueError(
            f"Non-monthly batch keys: {invalid_batches}. "
            "Use an isolated monthly state table or migrate annual data first."
        )

    if not files and not previous:
        raise FileNotFoundError(
            f"No eligible files for {args.source}"
        )

    untracked = (
        validate_destination_directory(fs, bronze_dir, config)
        - set(previous)
        - set(files)
    )

    if untracked:
        raise ValueError(
            f"Untracked Bronze batches: {sorted(untracked)}"
        )

    if spark.catalog.tableExists(table):

        verify_external_csv(
            spark,
            table,
            bronze_dir,
        )

    # Preserve previously ingested months even when their source files
    # are no longer available.
    for batch in previous.keys() - files.keys():

        state = previous[batch]

        destination = destination_for(
            config,
            bronze_dir,
            batch,
        )

        if (
            state.bronze_status != "SUCCESS"
            or state.bronze_file != destination
            or file_info(fs, destination) is None
        ):
            raise FileNotFoundError(
                f"Required recovery input missing for batch {batch}"
            )

        logger.info(
            "Retaining historical batch %s",
            batch,
        )

    if args.apply:
        create_state_table(spark, args.state_table)

    counts = {
        "planned": 0,
        "ingested": 0,
        "skipped": 0,
        "failed": 0,
    }

    failed_batches = []

    for batch, source in sorted(files.items()):

        destination = destination_for(
            config,
            bronze_dir,
            batch,
        )

        state_args = None

        try:

            old = previous.get(batch)

            action = decide_action(old)

            # Recover a missing or moved Bronze destination.
            if action == "SKIP" and (
                old.bronze_file != destination
                or file_info(fs, destination) is None
            ):
                action = "RECOVER_DESTINATION"

            logger.info(
                "Batch %s: %s",
                batch,
                action,
            )

            if action == "SKIP":
                if old.source_file != source.path:
                    logger.warning(
                        "Batch %s was already ingested from %s; skipping %s",
                        batch,
                        old.source_file,
                        source.path,
                    )
                counts["skipped"] += 1
                continue

            # Calculate checksum only for files requiring ingestion.
            checksum = hash_file(source.path)

            # Revalidate the month against the exact file version being
            # checksummed. This applies to standard and nonstandard names:
            # standard names must agree with content; inferred names must
            # continue to resolve to the same batch.
            verified_batch = infer_batch_from_content(
                spark, args.source, source.path
            )
            if verified_batch != batch:
                raise ValueError(
                    f"Source filename/content batch mismatch or file changed "
                    f"before ingestion: {source.name} (expected {batch}, "
                    f"found {verified_batch})"
                )

            if hash_file(source.path) != checksum:
                raise ValueError(
                    f"Source file changed while validating batch: {source.name}"
                )

            state_args = (
                spark,
                args.state_table,
                args.source,
                batch,
                source.path,
                destination,
                checksum,
            )

            counts["planned"] += 1

            # Dry-run mode performs no storage or state writes.
            if not args.apply:
                continue

            write_state(
                *state_args,
                "PENDING",
                action,
            )

            verified_copy(
                fs,
                source,
                destination,
                staging,
                checksum,
                hash_file,
            )

            write_state(
                *state_args,
                "SUCCESS",
                action,
            )

            counts["ingested"] += 1

        except Exception as error:

            logger.exception(
                "Ingestion failed for batch %s",
                batch,
            )

            counts["failed"] += 1
            failed_batches.append(batch)

            if args.apply and state_args is not None:

                try:

                    write_state(
                        *state_args,
                        "FAILED",
                        str(error),
                    )

                except Exception:

                    logger.exception(
                        "Could not record failed state for batch %s",
                        batch,
                    )

    logger.info(
        "File processing summary: %s",
        counts,
    )

    if failed_batches:
        raise RuntimeError(
            f"Failed monthly batches: {failed_batches}"
        )

    if args.apply:

        register_external_csv(
            spark,
            table,
            bronze_dir,
            csv_options,
        )

    return counts


def run_ingestion(
    spark,
    fs,
    args,
    hash_file,
    audit_writer=None,
):
    """Execute one source and audit its final result."""

    task = f"generic_{args.source}"

    logger = get_logger(
        "media",
        "bronze",
        task,
    )

    identifier = r"[A-Za-z_][A-Za-z0-9_]*"
    qualified = rf"{identifier}\.{identifier}\.{identifier}"

    if (
        not re.fullmatch(identifier, args.catalog)
        or not re.fullmatch(identifier, args.bronze_schema)
        or not re.fullmatch(qualified, args.state_table)
        or (
            args.audit_table
            and not re.fullmatch(qualified, args.audit_table)
        )
    ):
        raise ValueError(
            "Invalid catalog, schema or table identifier"
        )

    for path in (
        args.media_source_path,
        args.bronze_adls_path,
    ):

        parsed = urlparse(path)

        if (
            parsed.scheme != "abfss"
            or not parsed.netloc
            or parsed.query
            or parsed.fragment
            or "'" in path
            or "\\" in path
            or any(
                part in {".", ".."}
                for part in parsed.path.split("/")
            )
        ):
            raise ValueError("Invalid ADLS path")

    # Keep preview writes isolated until production migration is approved.
    if args.apply and (
        args.bronze_schema.lower() != "bronze_preview"
        or args.bronze_adls_path.rstrip("/").rsplit("/", 1)[-1].lower()
        != "bronze_preview"
        or args.state_table.split(".")[-1].lower()
        != "media_ingestion_state_preview"
        or (
            args.audit_table
            and args.audit_table.split(".")[-1].lower()
            != "pipeline_audit_preview"
        )
    ):
        raise ValueError(
            "Apply mode requires isolated preview destinations"
        )

    audit_enabled = (
        args.apply
        and args.audit_table
        and audit_writer is not None
    )

    logger.info(
        "Starting %s ingestion for %s",
        "APPLY" if args.apply else "DRY RUN",
        args.source,
    )

    try:

        counts = _process_source(
            spark,
            fs,
            args,
            hash_file,
            logger,
        )

        if audit_enabled:

            audit_writer(
                spark,
                args.audit_table,
                "media",
                "bronze",
                task,
                "SUCCESS",
                None,
                str(counts),
            )

        logger.info(
            "Source ingestion completed: %s | %s",
            args.source,
            counts,
        )

        return counts

    except Exception as error:

        logger.exception(
            "Source ingestion failed: %s",
            args.source,
        )

        if audit_enabled:

            try:

                audit_writer(
                    spark,
                    args.audit_table,
                    "media",
                    "bronze",
                    task,
                    "FAILED",
                    None,
                    str(error),
                )

            except Exception:

                logger.exception(
                    "Could not record failure audit"
                )

        raise


def main():
    """Initialize Spark and run the workflow task."""

    from databricks.sdk import WorkspaceClient
    from pyspark.sql import SparkSession
    from utils.hashing import calculate_file_hash
    from utils.audit import write_audit

    args = parse_arguments()

    spark = SparkSession.builder.appName(
        f"Media Bronze - {args.source}"
    ).getOrCreate()

    try:

        run_ingestion(
            spark,
            WorkspaceClient().dbutils.fs,
            args,
            lambda path: calculate_file_hash(spark, path),
            write_audit,
        )

    finally:
        spark.stop()


if __name__ == "__main__":
    main()