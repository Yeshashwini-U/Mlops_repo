# Databricks notebook source

"""
Validate and publish final Geography store weights to ADLS.

The Media Pipeline consumes the published CSV data.
"""

import json

from pyspark.sql import functions as F

from utils.logger import get_logger
from utils.audit import write_audit

dbutils.widgets.text("catalog", "")
dbutils.widgets.text("gold_adls_path", "")

catalog = dbutils.widgets.get("catalog")
gold_adls_path = dbutils.widgets.get("gold_adls_path")

logger = get_logger("geography", "gold", "final_store_weights")
row_count = 0

try:
    logger.info("Final Geography publication started")

    if not catalog or not gold_adls_path:
        raise ValueError("Catalog or Gold ADLS path is missing")

    source = f"{catalog}.gold.province_store_weight"

    # Prepare exactly the five columns required by Media.
    df = spark.table(source).select(
        F.col("store_id").cast("string").alias("store_id"),
        "city_name",
        "province_name",
        "fsa",
        "store_weight"
    )

    # Ensure that every store has a valid record.
    if df.filter(
        F.col("store_id").isNull()
        | F.col("city_name").isNull()
        | F.col("province_name").isNull()
        | F.col("fsa").isNull()
        | F.col("store_weight").isNull()
        | F.isnan("store_weight")
    ).limit(1).count():
        raise ValueError("Gold output contains null or invalid values")

    # Verify that each store appears exactly once.
    if df.groupBy("store_id").count().filter(
        F.col("count") > 1
    ).limit(1).count():
        raise ValueError("Duplicate store IDs in Gold output")

    # Every province must have total store weight of 100%.
    province_totals = df.groupBy("province_name").agg(
        F.sum("store_weight").alias("total_weight")
    )

    if province_totals.filter(
        F.abs(F.col("total_weight") - 100.0) > 0.0001
    ).limit(1).count():
        raise ValueError("Province weights do not sum to 100%")

    row_count = df.count()

    if row_count == 0:
        raise ValueError("Final Gold output is empty")

    # -----------------------------------------------------
    # Publish final Geography store weights to ADLS in CSV
    # format instead of Delta format.
    #
    # coalesce(1) produces a single CSV data file.
    # overwrite replaces the previous output.
    # header retains the column names.
    # -----------------------------------------------------

    (
        df.coalesce(1)
        .write
        .mode("overwrite")
        .option("header", "true")
        .format("csv")
        .save(gold_adls_path)
    )

    logger.info(
        "Published %s stores to ADLS in CSV format: %s",
        row_count,
        gold_adls_path
    )

    # Verify that the published CSV contains all output rows.
    published_df = (
        spark.read
        .option("header", "true")
        .schema(df.schema)
        .csv(gold_adls_path)
    )

    published_count = published_df.count()

    if published_count != row_count:
        raise ValueError(
            f"Published CSV has {published_count} rows; "
            f"expected {row_count}"
        )

    logger.info(
        "Published CSV validated successfully: %s rows",
        published_count
    )

    # Record the source hashes computed by 00_check_geo_changes
    # only now that the full pipeline has succeeded, so the next
    # run can skip unchanged sources.
    source_hashes = dbutils.jobs.taskValues.get(
        taskKey="00_check_geo_changes",
        key="source_hashes",
        default="",
        debugValue=""
    )

    if source_hashes:
        (
            spark.createDataFrame(
                list(json.loads(source_hashes).items()),
                "source_name STRING, checksum STRING"
            )
            .withColumn("updated_at", F.current_timestamp())
            .createOrReplaceTempView("new_geography_source_state")
        )

        spark.sql(f"""
            MERGE INTO {catalog}.control.geography_source_state t
            USING new_geography_source_state s
            ON t.source_name = s.source_name
            WHEN MATCHED THEN UPDATE SET
                t.checksum = s.checksum,
                t.updated_at = s.updated_at
            WHEN NOT MATCHED THEN INSERT *
        """)

        logger.info("Geography source state updated")

    else:
        logger.warning(
            "No source hashes from 00_check_geo_changes "
            "(not running as a job); source state not updated"
        )

    write_audit(
        spark, f"{catalog}.control.pipeline_audit",
        "geography", "gold", "final_store_weights",
        "SUCCESS", row_count
    )

except Exception:
    logger.exception("Final Geography publication failed")
    raise