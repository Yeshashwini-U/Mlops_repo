---
name: pipeline-reporting
description: >
  Generate intelligent pipeline execution reports exclusively
  for the  Mlops_repo repository. Use for Databricks
  job execution summaries, audit analysis, data quality reports,
  pipeline performance analysis, failure explanations, and
  report publication to configured storage locations.
  Do not use for unrelated repositories or projects.
---
## Repository Scope and Activation Restrictions

This skill is exclusively designed for the Sobeys Marketing
Mix Modelling (MMM) project within the Mlops_repo repository.

### Activation Requirements

- Verify that the target project is Mlops_repo before applying
  this skill.
- Follow the repository-level AGENTS.md instructions.
- Apply this skill to the Geography pipeline, Media pipeline,
  and future pipelines within Mlops_repo.
- Use the existing repository code, configurations, documentation,
  and verified runtime information as authoritative sources.

### Restrictions

- Do not apply this skill to unrelated repositories.
- Do not transfer Sobeys-specific business logic to other projects.
- Do not access or modify unrelated repository files.
- Do not assume repository context solely from the user's identity
  or previous conversations.
- Manual skill invocation does not override repository restrictions.
- If repository context cannot be verified, stop applying this
  skill and request clarification.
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
