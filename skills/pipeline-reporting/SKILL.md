---
name: pipeline-reporting
description: Generate evidence-based Databricks pipeline execution summaries, operational reports and data quality reports from available job and audit records.
---

# Pipeline Reporting

## Workflow

1. Identify reporting period, job/run identifiers, audience, available task results and audit records.
2. Retrieve authorized evidence; distinguish actual task status from inferred status and avoid double-counting retries.
3. Summarize execution status, timing, task outcomes, row counts where recorded, quality checks, failures and recommended actions. Mark unavailable metrics explicitly.
4. Separate deterministic metrics from AI interpretation. Never manufacture missing data or expose credentials or sensitive rows.
5. Produce Markdown using sections: Run summary, Task outcomes, Data quality, Exceptions, Recommended actions, Evidence and limitations.
6. If persistence is requested, use the existing authorized ADLS report path and naming convention; do not change the folder structure or write without authorization. Confirm a write only if verified.

Example: A run with no source changes can legitimately skip downstream tasks; explain the condition without labeling skipped tasks as failed.

Edge case: If audit records are partial, label the report incomplete and identify the missing records.
