---
name: data-engineering
description: >
  Develop, maintain, and optimize data engineering pipelines
  exclusively within the  Mlops_repo repository.
  Use for data ingestion, transformation, PySpark, Delta Lake,
  Unity Catalog, Medallion Architecture, and Databricks workflow
  development. Do not use for unrelated repositories or projects.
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
