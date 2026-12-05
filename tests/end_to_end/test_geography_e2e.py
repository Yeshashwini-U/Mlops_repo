
"""
PURPOSE:
End-to-End testing for the Sobeys MMM Geography Pipeline.

This file verifies that:
1. The deployed Databricks Geography workflow can be triggered.
2. The workflow completes successfully.
3. The final Geography Gold Delta table exists.
4. The final table contains the five columns needed by Media.
5. The final table contains store data.

Unlike integration testing, this test executes the workflow.

IMPORTANT:
Run this from a separate test process against a development Job.
Do not run it inside the Geography workflow itself.

An unchanged-source run may skip Geography processing.
To test a complete refresh, use controlled changed source files.
"""

import os
from datetime import timedelta

from databricks.sdk import WorkspaceClient
from pyspark.sql import SparkSession


def test_geography_end_to_end():
    """
    PURPOSE:
    Trigger the Databricks workflow and check its final result.

    A successful workflow means all required tasks completed,
    including any configured Gold validation task.
    """

    # Read the development Job ID and Unity Catalog name.
    job_id = os.environ.get("GEO_JOB_ID")
    catalog = os.environ.get("MMM_CATALOG")

    if not job_id or not catalog:
        raise ValueError(
            "GEO_JOB_ID and MMM_CATALOG must be configured"
        )

    # Connect to Databricks using configured authentication.
    client = WorkspaceClient()

    # Execute the actual Geography workflow.
    # Wait until the workflow reaches a terminal state.
    run = client.jobs.run_now(
        job_id=int(job_id)
    ).result(
        timeout=timedelta(minutes=60)
    )

    # Verify that the Databricks Job completed successfully.
    assert run.state is not None
    assert run.state.result_state is not None

    assert run.state.result_state.value == "SUCCESS", (
        f"Geography workflow failed: {run.state}"
    )

    # Connect to Spark to inspect the published Gold table.
    spark = SparkSession.builder.getOrCreate()

    table_name = f"{catalog}.gold.store_weights"

    # Confirm that the final table was published.
    assert spark.catalog.tableExists(table_name), (
        f"Final Gold table does not exist: {table_name}"
    )

    df = spark.table(table_name)

    # Media requires exactly these five output columns.
    expected_columns = [
        "store_id",
        "city_name",
        "province_name",
        "fsa",
        "store_weight"
    ]

    assert df.columns == expected_columns, (
        "Gold table does not match the Media input schema"
    )

    # Confirm that the workflow produced usable output.
    assert df.count() > 0, (
        "Geography Gold table is empty"
    )
