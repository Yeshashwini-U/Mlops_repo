---
name: data-engineering
description: Develop or modify existing Databricks ingestion, transformation, Bronze, Silver or Gold notebooks and pipeline logic while preserving project contracts.
---

# Data Engineering

## Workflow

1. Inspect relevant notebooks, source schemas, configuration, downstream consumers and current job dependencies.
2. Identify target layer, data grain, keys, write mode, business rules and expected outputs. Flag unresolved requirements before changing semantics.
3. Design the smallest change consistent with existing conventions. Keep raw data fidelity in Bronze, cleansing and conformance in Silver, and business-ready outputs in Gold, subject to actual project contracts.
4. Implement parameterized transformations using Spark-native operations where suitable. Check join cardinality, null handling and retry behavior.
5. Review schema and output compatibility; use the data-validation skill when available. Execute only authorized checks in an appropriate environment.
6. Return changed files, rationale, test evidence and unresolved issues.

Example: Add a Silver transformation without changing downstream columns. Verify keys, row counts and schema against the existing contract.

Edge case: If a requested incremental load conflicts with the current full-refresh design, explain the trade-off and propose it separately.
