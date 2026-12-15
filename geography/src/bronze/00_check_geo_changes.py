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
dbutils.widgets.text("bronze_adls_path", "")

for source in sources:
    dbutils.widgets.text(f"{source}_path", "")

catalog = dbutils.widgets.get("catalog")
bronze_adls_path = dbutils.widgets.get("bronze_adls_path").rstrip("/")

source_paths = {
    source: dbutils.widgets.get(f"{source}_path")
    for source in sources
}


# Validate parameters
if not catalog or not all(source_paths.values()):
    raise ValueError("Catalog and all Geography source paths are required")

if not bronze_adls_path:
    raise ValueError("Bronze ADLS path is required")

if not catalog.replace("_", "").isalnum():
    raise ValueError(f"Invalid catalog name: {catalog}")

if not bronze_adls_path.startswith("abfss://"):
    raise ValueError("Invalid Bronze ADLS path")


# Initialize schemas, Bronze ADLS directory and control tables
try:
    for schema in ["bronze", "control", "silver", "gold"]:
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog}`.{schema}")

    # Create the Bronze ADLS directory if it does not exist.
    dbutils.fs.mkdirs(bronze_adls_path)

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
            "Verify catalog, schema, external location and table creation privileges."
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


# Define the expected CSV files in Bronze ADLS
bronze_files = {
    "province": "PROVINCE.csv",
    "city": "CITY.csv",
    "city_fsa": "FSA.csv",
    "store_master": "STORE MASTER.csv"
}


# Define the expected Bronze external CSV tables
bronze_tables = {
    "province": "province_raw",
    "city": "city_raw",
    "city_fsa": "city_fsa_raw",
    "store_master": "store_master_raw"
}


# Retrieve registered Bronze table metadata
existing_tables = {
    row["table_name"]: row
    for row in spark.sql(f"""
        SELECT
            TABLE_NAME AS table_name,
            TABLE_TYPE AS table_type,
            DATA_SOURCE_FORMAT AS data_format,
            STORAGE_PATH AS storage_path
        FROM `{catalog}`.information_schema.tables
        WHERE TABLE_SCHEMA = 'bronze'
    """).collect()
}


# Check whether Bronze ingestion is required
def bronze_ingestion_required(source_name):

    source_directory = f"{bronze_adls_path}/{source_name}"
    table_name = bronze_tables[source_name]

    # Create the source-specific ADLS directory if required.
    dbutils.fs.mkdirs(source_directory)

    # Retrieve physically ingested CSV files.
    existing_files = {
        file.name
        for file in dbutils.fs.ls(source_directory)
        if file.isFile()
    }

    # Check whether the expected external table exists.
    table_details = existing_tables.get(table_name)

    if table_details is not None:

        if (
            table_details["table_type"] != "EXTERNAL"
            or table_details["data_format"] != "CSV"
        ):
            raise ValueError(
                f"Bronze table {table_name} must be an External CSV table"
            )

        if (
            not table_details["storage_path"]
            or table_details["storage_path"].rstrip("/") != source_directory
        ):
            raise ValueError(
                f"Invalid storage location for Bronze table {table_name}"
            )

    # Ingestion is required if the CSV file or table is missing.
    return (
        bronze_files[source_name] not in existing_files
        or table_details is None
    )


# Publish individual ingestion flags
ingestion_flags = {}

for source_name, result in results.items():

    bronze_required = bronze_ingestion_required(source_name)

    ingestion_required = (
        result["changed"]
        or bronze_required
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