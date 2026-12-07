# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///

import json

from utils.hashing import detect_source_changes


# Receive workflow parameters
sources = ["province", "city", "city_fsa", "store_master"]

dbutils.widgets.text("catalog", "")

for source in sources:
    dbutils.widgets.text(f"{source}_path", "")

catalog = dbutils.widgets.get("catalog")

source_paths = {
    source: dbutils.widgets.get(f"{source}_path")
    for source in sources
}


# Validate parameters
if not catalog or not all(source_paths.values()):
    raise ValueError("Catalog and all Geography source paths are required")

if not catalog.replace("_", "").isalnum():
    raise ValueError(f"Invalid catalog name: {catalog}")


# Initialize schemas and control tables
try:
    for schema in ["bronze", "control", "silver", "gold"]:
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog}`.{schema}")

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
            "Verify catalog, schema and table creation privileges."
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

any_geo_changed = any(result["changed"] for result in results.values())


# Check whether Bronze table registration is required
def bronze_registration_required(source_name, source_path):
    table_name = f"{catalog}.bronze.{source_name}"

    if not spark.catalog.tableExists(table_name):
        return True

    details = {
        row.col_name: row.data_type
        for row in spark.sql(
            f"DESCRIBE TABLE EXTENDED {table_name}"
        ).collect()
    }

    return (
        (details.get("Provider") or "").lower() != "csv"
        or (details.get("Location") or "").rstrip("/") != source_path.rstrip("/")
    )


# Publish individual ingestion flags
for source_name, result in results.items():
    registration_required = bronze_registration_required(
        source_name, source_paths[source_name]
    )

    ingestion_required = result["changed"] or registration_required

    dbutils.jobs.taskValues.set(
        key=f"{source_name}_changed",
        value=str(ingestion_required).lower()
    )

    if result["changed"]:
        status = "CHANGED"
    elif registration_required:
        status = "UNCHANGED (Bronze registration required)"
    else:
        status = "UNCHANGED"

    print(f"{source_name}: {status}")


# Publish the overall flag for Silver and Gold processing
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