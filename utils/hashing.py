
"""
Shared utility for detecting source file changes using SHA-256.
"""

from pyspark.sql import functions as F


def calculate_file_hash(spark, file_path):
    """Generate a SHA-256 hash from the contents of one file."""

    file_hashes = (
        spark.read
        .format("binaryFile")
        .load(file_path)
        .select(
            F.sha2(F.col("content"), 256).alias("file_hash")
        )
        .limit(2)
        .collect()
    )

    # Each source path must represent exactly one file.
    if len(file_hashes) != 1:
        raise ValueError(
            f"Expected exactly one file at: {file_path}"
        )

    return file_hashes[0]["file_hash"]


def detect_source_changes(spark, source_paths, previous_hashes):
    """Compare source file hashes with their last successful versions."""

    results = {}

    for source_name, file_path in source_paths.items():

        current_hash = calculate_file_hash(spark, file_path)
        previous_hash = previous_hashes.get(source_name)

        # A missing previous hash is treated as a change so the first run ingests.
        results[source_name] = {
            "changed": current_hash != previous_hash,
            "current_hash": current_hash,
            "previous_hash": previous_hash
        }

    return results
