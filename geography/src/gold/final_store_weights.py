# Databricks notebook source

"""
PURPOSE:
    Publish final Geography store weights to ADLS in CSV format.
    The published CSV is consumed by the Media pipeline.

INPUT TABLE:
    gold.province_store_weight

OUTPUT COLUMNS:
    store_id
    city_name
    province_name
    fsa
    banner
    store_weight

VALIDATIONS:
    1. Existing output columns must not contain NULL or NaN values.
    2. Each store_id must appear only once.
    3. Store weights within each province must sum to 100%.
    4. Final output must contain at least one record.
    5. Published CSV row count must match the calculated row count.
"""

import json

from pyspark.sql import functions as F
from utils.logger import get_logger
from utils.audit import write_audit


# Retrieve workflow parameters.
dbutils.widgets.text("catalog", "")
dbutils.widgets.text("gold_adls_path", "")
dbutils.widgets.text("source_hashes", "")

catalog = dbutils.widgets.get("catalog")
gold_adls_path = dbutils.widgets.get("gold_adls_path")

logger = get_logger("geography", "gold", "final_store_weights")


try:
    logger.info("Final Geography publication started")

    # Read the province weights that Media uses after publication.
    source = f"{catalog}.gold.province_store_weight"

    # -----------------------------------------------------
    # VALIDATION 1: NULL AND INVALID OUTPUT VALUES
    # -----------------------------------------------------

    # Ensure the original five columns required by the Media
    # pipeline contain valid, non-null values.
    if spark.sql(f"""
        SELECT store_id
        FROM {source}
        WHERE store_id IS NULL
            OR city_name IS NULL
            OR province_name IS NULL
            OR fsa IS NULL
            OR store_weight IS NULL
            OR ISNAN(store_weight)
    """).take(1):
        raise ValueError("Gold output contains null or invalid values")

    # -----------------------------------------------------
    # VALIDATION 2: DUPLICATE STORE IDs
    # -----------------------------------------------------

    # Each store must appear exactly once in the final output
    # to prevent duplicate media expenditure allocation.
    if spark.sql(f"""
        SELECT store_id
        FROM {source}
        GROUP BY store_id
        HAVING COUNT(*) > 1
    """).take(1):
        raise ValueError("Duplicate store IDs in Gold output")

    # -----------------------------------------------------
    # VALIDATION 3: PROVINCE WEIGHT TOTAL
    # -----------------------------------------------------

    # Store weights within each province must sum to 100%.
    # A tolerance of 0.0001 accounts for floating-point precision.
    if spark.sql(f"""
        SELECT province_name
        FROM {source}
        GROUP BY province_name
        HAVING ABS(SUM(store_weight) - 100.0) > 0.0001
    """).take(1):
        raise ValueError("Province weights do not sum to 100%")

    # -----------------------------------------------------
    # PREPARE FINAL OUTPUT
    # -----------------------------------------------------

    # Select only the six columns required by the Media pipeline.
    # Convert store_id to STRING to maintain the expected data type.
    result = spark.sql(f"""
        SELECT
            CAST(store_id AS STRING) AS store_id,
            city_name,
            province_name,
            fsa,
            banner,
            store_weight
        FROM {source}
    """)

    # -----------------------------------------------------
    # VALIDATION 4: EMPTY OUTPUT
    # -----------------------------------------------------

    # Prevent the existing ADLS output from being overwritten
    # with an empty dataset.
    row_count = result.count()

    if row_count == 0:
        raise ValueError("Final Gold output is empty")

    # -----------------------------------------------------
    # PUBLISH FINAL CSV TO ADLS
    # -----------------------------------------------------

    # coalesce(1): Generate a single CSV data file.
    # overwrite: Replace the previous published output.
    # header: Include column names in the CSV file.
    (
        result.coalesce(1)
        .write.format("csv")
        .mode("overwrite")
        .option("header", "true")
        .save(gold_adls_path)
    )

    logger.info(
        "Published %s stores to ADLS: %s",
        row_count,
        gold_adls_path
    )

    # -----------------------------------------------------
    # VALIDATION 5: PUBLISHED CSV ROW COUNT
    # -----------------------------------------------------

    # Read the published CSV and confirm that all calculated
    # store records have been successfully written to ADLS.
    published_count = (
        spark.read
        .option("header", "true")
        .schema(result.schema)
        .csv(gold_adls_path)
        .count()
    )

    if published_count != row_count:
        raise ValueError(
            f"Published CSV contains {published_count} rows; "
            f"expected {row_count}"
        )

    logger.info("Published CSV validated: %s rows", published_count)

    # -----------------------------------------------------
    # UPDATE GEOGRAPHY SOURCE HASHES
    # -----------------------------------------------------

    # Retrieve the SHA-256 hashes passed from the parent
    # workflow through the Gold Run Job parameter.
    #
    # Task values cannot be accessed directly across
    # separate parent and child job runs.
    source_hashes = dbutils.widgets.get("source_hashes")

    if source_hashes:

        # Convert the source hashes into a DataFrame and add
        # the timestamp at which the source state is updated.
        spark.createDataFrame(
            list(json.loads(source_hashes).items()),
            "source_name STRING, checksum STRING"
        ).withColumn(
            "updated_at", F.current_timestamp()
        ).createOrReplaceTempView("new_geography_source_state")

        # Update existing source hashes and insert new source records.
        # These hashes are used during the next pipeline execution
        # to determine whether the source files have changed.
        spark.sql(f"""
            MERGE INTO {catalog}.control.geography_source_state t
            USING new_geography_source_state s
                ON t.source_name = s.source_name

            WHEN MATCHED THEN UPDATE SET
                t.checksum = s.checksum,
                t.updated_at = s.updated_at

            WHEN NOT MATCHED THEN INSERT (
                source_name, checksum, updated_at
            )
            VALUES (
                s.source_name, s.checksum, s.updated_at
            )
        """)

        logger.info("Geography source state updated")

    else:
        logger.warning("Source hashes unavailable; source state not updated")

    # -----------------------------------------------------
    # SUCCESS LOGGING AND AUDITING
    # -----------------------------------------------------

    # Record successful CSV publication and the number of stores.
    write_audit(
        spark,
        f"{catalog}.control.pipeline_audit",
        "geography",
        "gold",
        "final_store_weights",
        "SUCCESS",
        row_count
    )

    logger.info("Final Geography publication completed")

except Exception:

    # Log the exception and mark the workflow task as failed.
    logger.exception("Final Geography publication failed")
    raise