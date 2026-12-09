---
name: pipeline-troubleshooting
description: >
  Diagnose and troubleshoot data engineering pipeline failures
  exclusively within the  Mlops_repo repository.
  Use for Databricks job failures, notebook errors, dependency
  issues, data quality failures, schema mismatches, storage
  access issues, and root cause analysis.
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
