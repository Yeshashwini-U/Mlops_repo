"""
End-to-end test for the Geography pipeline.

Triggers the Databricks workflow and validates the final CSV output.
Run this test separately, not inside the Geography workflow.
"""

import os
from datetime import timedelta

from databricks.sdk import WorkspaceClient
from databricks.connect import DatabricksSession


def test_geography_end_to_end():

    # Retrieve the Databricks Job ID and final ADLS output path
    # from environment variables to avoid hardcoding.
    job_id = os.environ.get("GEO_JOB_ID")
    gold_path = os.environ.get("GEO_GOLD_ADLS_PATH")

    # Ensure the required test parameters are available.
    if not job_id or not gold_path:
        raise ValueError(
            "GEO_JOB_ID and GEO_GOLD_ADLS_PATH are required"
        )

    # Establish a connection to the Databricks workspace.
    client = WorkspaceClient()

    # Trigger the Geography workflow and wait for its completion.
    # The test waits for a maximum of 60 minutes.
    run = client.jobs.run_now(
        job_id=int(job_id),
        job_parameters={"gold_adls_path": gold_path}
    ).result(timeout=timedelta(minutes=60))

    # Verify that the workflow completed successfully.
    # Stop the test if the workflow failed.
    assert (
        run.state
        and run.state.result_state
        and run.state.result_state.value == "SUCCESS"
    ), f"Geography workflow failed: {run.state}"

    # Connect to Databricks Serverless compute to validate
    # the final output stored in ADLS.
    spark = DatabricksSession.builder.serverless().getOrCreate()

    # Read the final Geography CSV using its first row as column names.
    df = spark.read.option("header", True).csv(gold_path)

    # Define the required output columns consumed by the Media pipeline.
    expected_columns = [
        "store_id",
        "city_name",
        "province_name",
        "fsa",
        "store_weight"
    ]

    # Validate that the output contains exactly the required columns
    # in the expected order.
    assert df.columns == expected_columns, (
        "Invalid Gold output columns"
    )

    # Ensure the published CSV contains store data.
    # Reading one row is sufficient to check whether it is empty.
    assert df.take(1), "Gold output is empty"