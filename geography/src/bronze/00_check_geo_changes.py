# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///

"""
PURPOSE:
    Detect whether geography source files changed since the last successful run.
    The job uses these flags to decide whether Bronze, Silver, and Gold rerun.

INPUT:
    Catalog, Bronze volume path, and the province, city, city-FSA, and store master paths.

OUTPUT:
    Task values for each source change flag, any_geo_changed, and the current source hashes.
"""

import json

from utils.hashing import detect_source_changes


# Receive workflow parameters
sources = ["province", "city", "city_fsa", "store_master"]

dbutils.widgets.text("catalog", "")
dbutils.widgets.text("bronze_volume_path", "")

for source in sources:
    dbutils.widgets.text(f"{source}_path", "")

catalog = dbutils.widgets.get("catalog")
bronze_volume_path = dbutils.widgets.get("bronze_volume_path")

source_paths = {
    source: dbutils.widgets.get(f"{source}_path")
    for source in sources
}


# Validate parameters
if not catalog or not all(source_paths.values()):
    raise ValueError("Catalog and all Geography source paths are required")

if not bronze_volume_path:
    raise ValueError("Bronze Volume path is required")

if not catalog.replace("_", "").isalnum():
    raise ValueError(f"Invalid catalog name: {catalog}")

if bronze_volume_path.rstrip("/") != f"/Volumes/{catalog}/bronze/raw_data":
    raise ValueError("Invalid Bronze Volume path")


# Initialize schemas, Bronze Managed Volume and control tables
try:
    for schema in ["bronze", "control", "silver", "gold"]:
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog}`.{schema}")

    # Create the Bronze Managed Volume if it does not exist.
    # Unity Catalog manages the underlying storage location.
    spark.sql(f"""
        CREATE VOLUME IF NOT EXISTS `{catalog}`.bronze.raw_data
    """)

    # Ensure the existing Bronze Volume is a Managed Volume.
    volume_details = spark.sql(f"""
        SELECT VOLUME_TYPE AS volume_type
        FROM `{catalog}`.information_schema.volumes
        WHERE VOLUME_SCHEMA = 'bronze'
          AND VOLUME_NAME = 'raw_data'
    """).first()

    if volume_details is None:
        raise ValueError("Bronze raw_data Volume not found")

    if volume_details["volume_type"] != "MANAGED":
        raise ValueError("Bronze raw_data must be a Managed Volume")

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS `{catalog}`.control.pipeline_audit (
            pipeline STRING,
            layer STRING,
            task STRING,
            status STRING,
            row_count BIGINT,
            executed_at TIMESTAMP,
            message STRING
        ) USING DELTA
    """)

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS `{catalog}`.control.geography_source_state (
            source_name STRING,
            checksum STRING,
            updated_at TIMESTAMP
        ) USING DELTA
    """)

except Exception as error:
    if "PERMISSION_DENIED" in str(error) or "Insufficient privileges" in str(error):
        raise PermissionError(
            f"Insufficient permissions to initialize catalog '{catalog}'. "
            "Verify catalog, schema, Volume and table creation privileges."
        ) from error
    raise


# Retrieve hashes from the last successful execution
state_table = f"{catalog}.control.geography_source_state"

previous_hashes = {
    row["source_name"]: row["checksum"]
    for row in spark.table(state_table).collect()
}


# Detect source file changes
results = detect_source_changes(spark, source_paths, previous_hashes)


# Define the expected CSV files in the Bronze Volume
bronze_files = {
    "province": "PROVINCE.csv",
    "city": "CITY.csv",
    "city_fsa": "FSA.csv",
    "store_master": "STORE MASTER.csv"
}


# Retrieve physically ingested CSV files from the Bronze Volume
existing_files = {
    file.name
    for file in dbutils.fs.ls(bronze_volume_path)
    if file.isFile()
}


# Check whether physical Bronze ingestion is required
def bronze_ingestion_required(source_name):
    return bronze_files[source_name] not in existing_files


# Publish individual ingestion flags
ingestion_flags = {}

for source_name, result in results.items():

    ingestion_required = (
        result["changed"]
        or bronze_ingestion_required(source_name)
    )

    ingestion_flags[source_name] = ingestion_required

    dbutils.jobs.taskValues.set(
        key=f"{source_name}_changed",
        value=str(ingestion_required).lower()
    )

    if result["changed"]:
        status = "CHANGED"
    elif ingestion_required:
        status = "UNCHANGED (Bronze ingestion required)"
    else:
        status = "UNCHANGED"

    print(f"{source_name}: {status}")


# Publish the overall flag for Silver and Gold processing
any_geo_changed = any(ingestion_flags.values())

dbutils.jobs.taskValues.set(
    key="any_geo_changed",
    value=str(any_geo_changed).lower()
)


# Pass current hashes to Gold for persistence after successful publication
dbutils.jobs.taskValues.set(
    key="source_hashes",
    value=json.dumps({
        name: result["current_hash"]
        for name, result in results.items()
    })
)

print(f"Geography refresh required: {any_geo_changed}")