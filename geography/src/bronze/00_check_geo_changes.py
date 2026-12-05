
# Databricks notebook source

"""
Purpose:
    Check whether any Geography source files have changed
    since the last successful Geography Pipeline execution.

Sources:
    1. Province
    2. City
    3. City-FSA
    4. Store Master

Execution:
    This is the first Geography task in our Databricks Workflow.

    It calls the shared hashing utility and publishes
    change flags to downstream Databricks tasks.

Pipeline behavior:
    - Ingest only the changed sources in Bronze.
    - If any source changes, rerun all Silver and Gold logic.
    - If no sources change, skip Geography processing.
"""

# Import the reusable hashing function from shared utils.
# This prevents duplicating hashing logic across pipelines.
from utils.hashing import detect_source_changes


# ---------------------------------------------------------
# STEP 1: RECEIVE PARAMETERS FROM DATABRICKS WORKFLOW
# ---------------------------------------------------------

# Create input widgets so paths and catalog names can be
# provided by Databricks Jobs rather than hardcoded.
#
# The first argument is the parameter name.
# The second argument is its default value.
# An empty default means the workflow must supply the value.

dbutils.widgets.text("catalog", "")
dbutils.widgets.text("province_path", "")
dbutils.widgets.text("city_path", "")
dbutils.widgets.text("city_fsa_path", "")
dbutils.widgets.text("store_master_path", "")


# Read the Unity Catalog name supplied by Databricks.
catalog = dbutils.widgets.get("catalog")


# Store the four Geography source names and their ADLS paths.
# The keys identify the sources and the values contain
# the corresponding file locations.
source_paths = {
    "province": dbutils.widgets.get("province_path"),
    "city": dbutils.widgets.get("city_path"),
    "city_fsa": dbutils.widgets.get("city_fsa_path"),
    "store_master": dbutils.widgets.get("store_master_path")
}


# ---------------------------------------------------------
# STEP 2: VALIDATE THE INPUT PARAMETERS
# ---------------------------------------------------------

# Verify that the catalog name is provided and that
# none of the four source file paths are empty.
#
# source_paths.values() returns all four paths.
# any() becomes True if at least one path is missing.
#
# If validation fails, raise an error to stop the task.
if not catalog or any(
    not path for path in source_paths.values()
):
    raise ValueError(
        "Catalog and all Geography source paths are required"
    )


# ---------------------------------------------------------
# STEP 3: LOAD PREVIOUSLY PROCESSED HASHES
# ---------------------------------------------------------

# Construct the Unity Catalog control table name.
#
# Example:
# sobeys_mmm.control.geography_source_state
#
# This table stores SHA-256 fingerprints associated
# with the last successfully published Geography output.
state_table = (
    f"{catalog}.control.geography_source_state"
)


# Initialize an empty dictionary for previous hashes.
# During the first run, no previous hashes may exist.
previous_hashes = {}


# Check whether the persistent Delta control table exists.
# If it exists, retrieve the saved hashes.
if spark.catalog.tableExists(state_table):

    # Read the control table and convert its rows into
    # a Python dictionary.
    #
    # Example result:
    # {
    #     "province": "abc123...",
    #     "city": "def456..."
    # }
    #
    # collect() is acceptable because this control table
    # contains only a small number of source records.
    previous_hashes = {
        row["source_name"]: row["checksum"]
        for row in spark.table(state_table).collect()
    }


# ---------------------------------------------------------
# STEP 4: DETECT CHANGES IN THE FOUR SOURCE FILES
# ---------------------------------------------------------

# Call the shared hashing utility.
#
# It calculates each current SHA-256 hash and compares
# it with the corresponding previously stored hash.
#
# Each source receives:
#   changed       -> True or False
#   current_hash  -> New file fingerprint
#   previous_hash -> Last successful fingerprint
results = detect_source_changes(
    spark,
    source_paths,
    previous_hashes
)


# ---------------------------------------------------------
# STEP 5: CHECK WHETHER GEOGRAPHY NEEDS TO RUN
# ---------------------------------------------------------

# Check whether at least one of the four sources changed.
#
# any() returns True if any source has changed.
#
# Because all Geography sources are interdependent,
# one changed source requires full Silver and Gold
# recalculation.
any_geo_changed = any(
    result["changed"]
    for result in results.values()
)


# ---------------------------------------------------------
# STEP 6: PUBLISH INDIVIDUAL CHANGE FLAGS
# ---------------------------------------------------------

# Loop through the comparison results for each source.
for source_name, result in results.items():

    # Create a task-value key for this source.
    #
    # Examples:
    # province_changed
    # city_changed
    # city_fsa_changed
    # store_master_changed
    task_key = f"{source_name}_changed"

    # Convert the Python Boolean into a lowercase string.
    #
    # True  -> "true"
    # False -> "false"
    #
    # Databricks If/else tasks can compare these values
    # to decide whether an ingestion task should execute.
    change_flag = str(result["changed"]).lower()

    # Publish the individual flag to Databricks Jobs.
    #
    # The Databricks Workflow reads this task value
    # when evaluating the corresponding ingestion condition.
    dbutils.jobs.taskValues.set(
        key=task_key,
        value=change_flag
    )

    # Print the source status for debugging and monitoring.
    status = (
        "CHANGED"
        if result["changed"]
        else "UNCHANGED"
    )

    print(f"{source_name}: {status}")


# ---------------------------------------------------------
# STEP 7: PUBLISH OVERALL GEOGRAPHY CHANGE FLAG
# ---------------------------------------------------------

# Publish a single flag indicating whether any Geography
# source changed.
#
# This determines whether downstream Silver and Gold
# processing is required.

dbutils.jobs.taskValues.set(
    key="any_geo_changed",
    value=str(any_geo_changed).lower()
)


# Print the final decision in the Databricks task output.
print(
    f"Geography refresh required: {any_geo_changed}"
)