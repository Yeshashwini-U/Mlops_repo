# Sobeys MMM - Data Engineering Platform

A data engineering platform for preparing weekly store-level media spend
for downstream Marketing Mix Modeling.

## Architecture

- Geography Pipeline
- Media Pipeline
- Bronze, Silver and Gold Medallion Architecture

## Technology Stack

- Python
- PySpark
- SQL
- Azure Databricks
- Azure Data Lake Storage
- Delta Lake
- Git and GitHub

## Repository layout

- `geography/` - geography notebooks for source checks, ingestion, cleaning, and store weights
- `media/` - media Bronze ingestion, Silver cleaning, and Gold spend processing
- `config/` - geography job defaults and shared media Silver and fiscal rules
- `utils/` - logging, audit, hashing, and incremental ingestion state
- `tests/` - unit, integration, end-to-end, and validation checks
- `docs/` - architecture, execution, data dictionary, and source-to-target notes

## Pipelines

The geography pipeline publishes store weights by store, province, and banner.
The media pipeline cleans six platforms and allocates weekly CAD spend to stores.
Final media Gold output is written as CSV to ADLS Gen2.

See `docs/architecture.md` and `docs/execution_guide.md` for the processing flow.
