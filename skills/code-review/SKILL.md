---
name: code-review
description: Review, clean, refactor or optimize existing Databricks Python, PySpark and SQL code without changing intended behavior.
---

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
