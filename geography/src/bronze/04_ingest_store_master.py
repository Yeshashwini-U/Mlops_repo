# Databricks notebook source

"""Register the original Store Master CSV in ADLS as a Bronze UC external CSV table (no copy)."""

from utils.logger import get_logger
from utils.audit import write_audit

dbutils.widgets.text("catalog", "")
dbutils.widgets.text("store_master_path", "")

catalog = dbutils.widgets.get("catalog")
source_path = dbutils.widgets.get("store_master_path")

DATASET = "store_master"

logger = get_logger("geography", "bronze", "ingest_store_master")
row_count = 0

try:
    logger.info("Store Master ingestion started")

    if not catalog or not source_path:
        raise ValueError("Catalog or Store Master path is missing")

    # Read the source CSV in place without inferring data types.
    # The source file itself is never modified.
    try:
        df = (
            spark.read
            .option("header", "true")
            .option("inferSchema", "false")
            .csv(source_path)
        )
        df = df.toDF(*[name.strip() for name in df.columns])
    except Exception as read_error:
        raise FileNotFoundError(
            f"Store Master CSV is unavailable or unreadable: "
            f"{source_path}. {read_error}"
        ) from read_error

    # The source file has no city column (store_id, fsa,
    # store_size). Store city and province are derived in
    # Silver from FSA -> City-FSA -> City -> Province, and
    # Silver fails if an FSA maps to more than one city.
    required = {"store_id", "fsa", "store_size"}
    missing = required - set(df.columns)

    if missing:
        raise ValueError(f"Missing columns: {sorted(missing)}")

    row_count = df.count()

    if row_count == 0:
        raise ValueError("Store Master source is empty")

    logger.info("Source records: %s", row_count)

    # -----------------------------------------------------
    # Register the ORIGINAL CSV file, in place, as a Unity
    # Catalog external CSV table. Only catalog metadata is
    # created: the source file is never copied, moved or
    # rewritten.
    # -----------------------------------------------------
    target_table = f"{catalog}.bronze.{DATASET}"
    source_location = source_path.rstrip("/")

    # Every header column is STRING so Bronze exposes the
    # original values exactly; typing happens in Silver.
    columns_ddl = ", ".join(
        f"`{name}` STRING" for name in df.columns
    )

    try:
        # Idempotency: keep an existing registration that already
        # matches (CSV provider, same source file, same columns).
        up_to_date = False

        if spark.catalog.tableExists(target_table):
            details = {
                row.col_name: row.data_type
                for row in spark.sql(
                    f"DESCRIBE TABLE EXTENDED {target_table}"
                ).collect()
            }
            up_to_date = (
                (details.get("Provider") or "").lower() == "csv"
                and (details.get("Location") or "").rstrip("/")
                == source_location
                and spark.table(target_table).columns == df.columns
            )

        if up_to_date:
            # Keep the registration. REFRESH TABLE is not supported
            # on serverless; external CSV files are read at query
            # time, and freshness is verified against the source
            # file below.
            logger.info("%s already registered correctly", target_table)
        else:
            # Dropping an EXTERNAL table removes only the catalog
            # entry; it never deletes the underlying CSV file.
            spark.sql(f"DROP TABLE IF EXISTS {target_table}")
            escaped_location = source_location.replace("'", "\\'")
            spark.sql(f"""
                CREATE TABLE {target_table} ({columns_ddl})
                USING CSV
                OPTIONS (header 'true')
                LOCATION '{escaped_location}'
            """)
            logger.info(
                "Registered %s on %s", target_table, source_location
            )

    except Exception as bronze_error:
        message = str(bronze_error)
        if any(marker in message for marker in [
            "PERMISSION_DENIED", "Insufficient privileges",
            "AuthorizationPermissionMismatch", "AuthorizationFailure"
        ]):
            raise PermissionError(
                f"Cannot register {target_table} on {source_location}. "
                f"The job identity needs READ FILES and CREATE EXTERNAL "
                f"TABLE on the external location covering the source "
                f"file, and USE SCHEMA plus CREATE TABLE on "
                f"{catalog}.bronze. Original error: {message}"
            ) from bronze_error
        raise

    # The registered table must expose exactly the source rows.
    bronze_df = spark.table(target_table)
    bronze_count = bronze_df.count()

    if bronze_count != row_count:
        raise ValueError(
            f"{target_table} has {bronze_count} rows; "
            f"source has {row_count}"
        )

    # Freshness check (serverless-compatible): the table must return
    # exactly the current file content, so changed values are what
    # Silver reads. Fails loudly instead of passing stale data.
    if (bronze_df.exceptAll(df).limit(1).count()
            or df.exceptAll(bronze_df).limit(1).count()):
        raise ValueError(
            f"{target_table} does not match the current content "
            f"of {source_location}"
        )

    logger.info(
        "Registered %s (%s rows) at %s",
        target_table, bronze_count, source_location
    )

    write_audit(
        spark, f"{catalog}.control.pipeline_audit",
        "geography", "bronze", "ingest_store_master",
        "SUCCESS", row_count
    )

except Exception as error:
    logger.exception("Store Master ingestion failed")

    if catalog:
        try:
            write_audit(
                spark, f"{catalog}.control.pipeline_audit",
                "geography", "bronze", "ingest_store_master",
                "FAILED", row_count, str(error)
            )
        except Exception:
            logger.exception("Audit write failed")

    raise