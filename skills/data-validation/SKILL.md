---
name: data-validation
description: Validate Databricks datasets, schemas, data quality, reconciliation and project business rules; develop deterministic checks and tests.
---

# Data Validation

## Workflow

1. Identify the dataset grain, expected schema, keys, business rules, thresholds and reference sources from confirmed contracts.
2. Select applicable checks: existence, schema, nulls, uniqueness, valid ranges, referential integrity, join cardinality, reconciliation and freshness.
3. Use deterministic Spark or SQL checks; distinguish mandatory failures from informational warnings. Do not invent thresholds.
4. For Geography store weights, verify the configured five-column output contract, unique store IDs, non-null required values, weights between zero and one, and provincial sums within the existing tolerance. Verify CSV publication when applicable and authorized.
5. Use bounded diagnostics and avoid exposing sensitive rows. Record expected versus observed results and exceptions.
6. Return a pass/fail/not-run matrix, evidence and recommended remediation. Do not repair data automatically.

Example: Check whether weights sum to one per province; use the established numerical tolerance or explicitly propose one if absent.

Edge case: Empty input must be evaluated against the contract, not automatically treated as success.
