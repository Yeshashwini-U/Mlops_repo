---
name: code-review
description: >
  Review, clean, refactor, and optimize data engineering code
  exclusively within the Mlops_repo repository.
  Use for code quality, performance, maintainability, coding
  standards, and removal of redundant code while preserving
  existing business logic. Do not use for unrelated repositories
  or projects.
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
# Code Review

## Workflow

1. Read the target code, callers, tests and output contracts before reviewing.
2. Identify correctness, security, maintainability and performance issues; cite file and line where available. Prioritize actual defects over style preferences.
3. Check unnecessary actions, repeated scans, joins, shuffles, driver collection, hardcoded settings and duplicated logic.
4. Propose minimal fixes. Do not change business logic, public interfaces or data types under the guise of cleanup.
5. If edits are requested, make targeted changes and inspect the diff. Run only authorized tests; compare outputs where possible.
6. Report findings by severity, changes, evidence and remaining risks.

Example: Replace an unnecessary repeated Spark action while preserving row-level outputs.

Edge case: If performance evidence is unavailable, describe a suspected issue as a hypothesis, not a measured improvement.
