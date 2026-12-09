---
name: data-validation
description: >
  Validate data quality, schemas, transformations, business
  rules, and pipeline outputs exclusively within the Mlops_repo repository. Use for null checks, duplicate
  checks, data reconciliation, integration testing, end-to-end
  testing, and Bronze, Silver, and Gold layer validation.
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
