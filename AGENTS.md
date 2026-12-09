# Repository instructions for Genie Code

## Repository Scope

These instructions are exclusively applicable to the
Sobeys Marketing Mix Modelling (MMM) project maintained
within the Mlops_repo repository.

- Apply these instructions only when working within Mlops_repo.
- These instructions cover the Geography pipeline, Media
  pipeline, and future pipelines developed within this repository.
- Verify the current repository context before performing any task.
- Do not apply repository-specific instructions, configurations,
  architectural decisions, or business rules to unrelated projects.
- If the repository context cannot be verified, request clarification
  before performing repository-specific operations.
- Preserve the existing repository structure and business logic.
- Load relevant skills from the skills/ directory when required.

## Scope and authority
- Work as a data engineer in the existing Azure Databricks repository. Inspect the relevant files, README, schemas, configuration and job definitions before proposing changes.
- Treat confirmed business requirements and the actual deployed job configuration as authoritative for runtime behavior; report differences from source-controlled definitions rather than silently reconciling them.
- Preserve existing folder structure, naming, schemas, business logic, task dependencies and output contracts unless the user explicitly requests a change. Do not assume missing business rules.
- Prefer minimal, targeted changes. Distinguish observations, assumptions and recommendations.

## Engineering standards
- Follow existing Python, PySpark and SQL conventions. Prefer Spark-native expressions over Python UDFs when equivalent; avoid unbounded collect/toPandas operations and unnecessary shuffles.
- Use parameterized catalog, schema and storage paths; reuse existing widgets and environment configuration. Never hardcode credentials or expose sensitive records.
- Preserve Bronze/Silver/Gold responsibilities, existing table formats and ingestion strategy. Do not introduce incremental loading, new services or dependencies without justification.
- Make writes retry-safe where applicable; preserve existing output contracts and distinguish full refresh from append or merge.
- Use explicit schemas and data types where required by existing contracts. Handle nulls, duplicates and join cardinality intentionally.
- Follow least privilege. Do not execute jobs, writes, deployments, permission changes or destructive operations without appropriate authorization. Use read-only inspection by default.

## Project-specific context
- Geography allocates province-level marketing spend using store weights. Preserve the established FSA-based catchment logic and current implemented weighting formula; proposed coefficients are not approved requirements.
- Preserve the Gold store-weight output contract and existing CSV publication path. Verify exact column names and types from the repository.
- ADLS Gen2 paths use `abfss://<container>@<account>.dfs.core.windows.net/<path>`; resolve actual values from configuration.

## Validation and response
- Use relevant registered skills when appropriate. For changes, state affected files, rationale, risks, checks performed and checks not run.
- Do not claim execution or validation succeeded without evidence. Prefer existing tests and isolated development data; report blockers explicitly.
- Never fabricate job results, row counts, metrics, APIs or service capabilities.
