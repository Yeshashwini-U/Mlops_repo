---
name: pipeline-troubleshooting
description: Diagnose failed Databricks jobs, tasks, notebook errors, data quality failures and unexpected pipeline execution behavior.
---

# Pipeline Troubleshooting

## Workflow

1. Obtain available job/run IDs, task states, timestamps, error messages and deployed configuration using authorized read-only access.
2. Locate the first causal failure, separating skipped/upstream-failed tasks from independently failed tasks. Inspect conditional outcomes and run-if rules.
3. Compare evidence against code, source availability, schema, permissions, configuration, compute and recent changes.
4. Rank hypotheses by evidence; distinguish confirmed root cause from plausible causes. Suggest minimal diagnostic checks.
5. Propose remediation, impact, retry safety and rollback approach. Do not restart jobs or modify production without authorization.
6. Report evidence, root cause confidence, affected tasks, proposed fix and validation plan.

Example: A skipped ingestion task after a false change-detection condition may be expected; inspect the deployed dependency graph before labeling it a failure.

Edge case: Missing logs or inaccessible run details mean root cause is unconfirmed; state the missing evidence.
