# FILE PURPOSE:
# Captures batch IDs, execution timestamps and source filenames.
# Records processing counts, recovery counts, quality statistics
# and pipeline execution status.

"""
Shared audit utility for Geography and Media pipelines.
Stores pipeline execution results in a Delta table.
"""

from datetime import datetime, timezone
from pyspark.sql.types import (
    StructType, StructField,
    StringType, LongType, TimestampType
)


def write_audit(
    spark, audit_table, pipeline, layer,
    task, status, row_count=0, message=""
):
    """Store one pipeline execution record."""

    schema = StructType([
        StructField("pipeline", StringType()),
        StructField("layer", StringType()),
        StructField("task", StringType()),
        StructField("status", StringType()),
        StructField("row_count", LongType()),
        StructField("executed_at", TimestampType()),
        StructField("message", StringType())
    ])

    # Prepare the execution details.
    data = [(
        pipeline,
        layer,
        task,
        status,
        row_count,
        datetime.now(timezone.utc).replace(tzinfo=None),
        message
    )]

    # Append the audit entry without removing previous runs.
    (
        spark.createDataFrame(data, schema)
        .write
        .format("delta")
        .mode("append")
        .saveAsTable(audit_table)
    )
