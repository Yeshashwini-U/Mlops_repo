
from pathlib import Path

ROOT = Path(__file__).parent

DESCRIPTIONS = {

    # =====================================================
    # CONFIGURATION
    # =====================================================

    "config/media.yml": [
        "Contains media platform names, ADLS volume paths, source filenames,",
        "column mappings, reference and target table names, fiscal calendar",
        "boundaries and processing settings."
    ],

    "config/media_mappings.yml": [
        "Contains standardization mappings for campaign name variations,",
        "province codes and aliases, retail banner aliases and currency",
        "variations used across media platforms."
    ],

    "config/media_quality_rules.yml": [
        "Defines common and platform-specific data quality rules,",
        "error and warning classifications, quarantine criteria, outlier",
        "thresholds and reconciliation tolerances."
    ],

    # =====================================================
    # MEDIA SOURCE PACKAGES
    # =====================================================

    "media/src/__init__.py": [
        "Initializes the media source directory as a Python package.",
        "Allows its modules to be imported by other Python files",
        "and Databricks notebooks."
    ],

    "media/src/bronze/__init__.py": [
        "Initializes the Bronze directory as a Python package.",
        "Supports importing raw ingestion, reference ingestion",
        "and Bronze validation modules."
    ],

    "media/src/silver/__init__.py": [
        "Initializes the Silver directory as a Python package.",
        "Supports importing media standardization, transformation,",
        "consolidation and aggregation modules."
    ],

    "media/src/gold/__init__.py": [
        "Initializes the Gold directory as a Python package.",
        "Supports importing the final MMM dataset preparation module."
    ],

    # =====================================================
    # MEDIA COMMON UTILITIES
    # =====================================================

    "media/src/silver/common/__init__.py": [
        "Initializes the common utilities directory as a Python package.",
        "Provides a shared location for reusable functions used",
        "across the six media platforms."
    ],

    "media/src/silver/common/config_utils.py": [
        "Reads and retrieves configurations, mappings and quality rules",
        "from YAML files. Provides reusable configuration access",
        "for the media processing pipeline."
    ],

    "media/src/silver/common/data_utils.py": [
        "Provides common data cleaning functions such as column renaming,",
        "whitespace removal, null handling, data type conversion",
        "and preservation of original source values."
    ],

    "media/src/silver/common/campaign_utils.py": [
        "Standardizes campaign IDs and names and matches records",
        "against the campaign master. Handles missing campaign names,",
        "campaign identity validation and applicability checks."
    ],

    "media/src/silver/common/date_utils.py": [
        "Standardizes date formats and detects invalid or ambiguous dates.",
        "Supports date recovery using campaign flights, fiscal year",
        "derivation and fiscal week calculation."
    ],

    "media/src/silver/common/geography_utils.py": [
        "Standardizes media-specific province and banner values",
        "and resolves aliases. Supports missing banner recovery",
        "and province-banner eligibility validation."
    ],

    "media/src/silver/common/financial_utils.py": [
        "Parses monetary values and standardizes currencies.",
        "Supports historical foreign exchange conversion to CAD,",
        "financial validation, negative spend and outlier detection."
    ],

    "media/src/silver/common/quality_utils.py": [
        "Provides reusable checks for missing values and duplicate records.",
        "Performs business validation, classifies data quality issues",
        "and identifies records eligible for Silver processing."
    ],

    "media/src/silver/common/reconciliation_utils.py": [
        "Checks whether records and financial amounts are accounted for",
        "across pipeline stages. Identifies data loss, duplication",
        "and media spend discrepancies."
    ],

    "media/src/silver/common/delta_utils.py": [
        "Provides reusable functions to read, write, append and merge",
        "Delta tables in Databricks. Supports historical loading",
        "and future incremental processing."
    ],

    "media/src/silver/common/audit.py": [
        "Captures batch IDs, execution timestamps and source filenames.",
        "Records processing counts, recovery counts, quality statistics",
        "and pipeline execution status."
    ],

    "media/src/silver/common/hash_utils.py": [
        "Generates consistent record hashes for duplicate detection",
        "and record change identification. Supports future",
        "incremental processing."
    ],

    # =====================================================
    # MEDIA BRONZE
    # =====================================================

    "media/src/bronze/load_bronze.py": [
        "Contains raw media ingestion logic and CSV reading configurations.",
        "Handles schema processing, batch identification and access",
        "to raw files without modifying original source data."
    ],

    "media/src/bronze/reference_ingestion.py": [
        "Loads campaign master, campaign applicability, campaign flights,",
        "banner-province eligibility and historical FX reference files.",
        "Validates and prepares the required reference Delta tables."
    ],

    "media/src/bronze/bronze_validation.py": [
        "Performs initial Bronze checks for file availability and mandatory",
        "columns. Validates schema consistency, record counts, source IDs",
        "and malformed CSV files."
    ],

    # =====================================================
    # MEDIA SILVER
    # =====================================================

    "media/src/silver/silver_pipeline.py": [
        "Defines the common execution sequence for all six media platforms.",
        "Coordinates cleaning, standardization, validation, quarantine",
        "separation, reconciliation and Silver Delta table writing."
    ],

    "media/src/silver/meta.py": [
        "Contains Meta-specific cleaning, transformations and validation.",
        "Handles platform-specific rules and anomalies that cannot",
        "be managed through common utilities or configurations."
    ],

    "media/src/silver/pinterest.py": [
        "Contains Pinterest-specific anomalies, transformations",
        "and additional business validation logic required",
        "to prepare standardized Silver data."
    ],

    "media/src/silver/google_ads.py": [
        "Contains Google Ads-specific cleaning and transformations.",
        "Handles platform-specific business validation, including",
        "unique geographical or financial requirements."
    ],

    "media/src/silver/flyers.py": [
        "Handles Flyer-specific transformations such as distribution type",
        "standardization, copies distributed validation, printing cost",
        "and distribution cost handling where applicable."
    ],

    "media/src/silver/tv.py": [
        "Handles TV-specific transformations such as television network",
        "standardization, spots aired validation and gross or net",
        "media cost handling where applicable."
    ],

    "media/src/silver/radio.py": [
        "Handles Radio-specific transformations such as station",
        "standardization, advertisement duration validation",
        "and radio-specific business rules."
    ],

    "media/src/silver/consolidation.py": [
        "Aligns the six cleaned media datasets to a common target schema.",
        "Combines them into one unified media dataset while preserving",
        "the identity of each source platform."
    ],

    "media/src/silver/weekly_aggregation.py": [
        "Aggregates standardized media spend and applicable metrics",
        "at the fiscal week, campaign, province, banner and platform",
        "levels according to the agreed aggregation grain."
    ],

    "media/src/silver/geography_media_combination.py": [
        "Combines aggregated media data with the geography team's",
        "processed datasets. Applies approved population-based weights",
        "or allocation rules to derive store-level media values."
    ],

    # =====================================================
    # MEDIA GOLD
    # =====================================================

    "media/src/gold/final_mmm_dataset.py": [
        "Prepares the final business-ready dataset for Marketing Mix Modeling.",
        "Handles required column selection, schema standardization,",
        "store-level weekly metrics, quality checks and reconciliation."
    ],

    # =====================================================
    # MEDIA QUARANTINE, VALIDATION AND EXPORT
    # =====================================================

    "media/quarantine/quarantine.py": [
        "Separates records with unresolved blocking issues from valid records.",
        "Preserves original values, rejection reasons, failed rule codes,",
        "source platform, batch ID and processing timestamps for reprocessing."
    ],

    "media/validation/data_quality_validation.py": [
        "Performs layer-level and end-to-end data validation.",
        "Checks completeness, uniqueness, validity, referential integrity,",
        "aggregation accuracy and financial consistency."
    ],

    "media/export/export_gold_to_adls.py": [
        "Exports the final validated Gold dataset to the designated ADLS",
        "location in the required output format for downstream",
        "Marketing Mix Modeling consumption."
    ],

    # =====================================================
    # MEDIA NOTEBOOKS - BRONZE
    # =====================================================

    "media/notebooks/bronze/01_media_ingestion.py": [
        "Databricks notebook that executes raw media ingestion",
        "and loading through Bronze volumes using functions",
        "from the load_bronze.py module."
    ],

    "media/notebooks/bronze/02_reference_ingestion.py": [
        "Databricks notebook that loads and validates reference files.",
        "Executes the creation or updating of reference Delta tables."
    ],

    "media/notebooks/bronze/03_bronze_validation.py": [
        "Databricks notebook that executes initial Bronze validation checks.",
        "Records validation results and Bronze-level audit information."
    ],

    # =====================================================
    # MEDIA NOTEBOOKS - SILVER
    # =====================================================

    "media/notebooks/silver/01_meta.py": [
        "Executes the Meta Bronze-to-Silver cleaning and transformation",
        "pipeline by calling the corresponding source module."
    ],

    "media/notebooks/silver/02_pinterest.py": [
        "Executes the Pinterest Bronze-to-Silver cleaning and transformation",
        "pipeline by calling the corresponding source module."
    ],

    "media/notebooks/silver/03_google_ads.py": [
        "Executes the Google Ads Bronze-to-Silver cleaning and transformation",
        "pipeline by calling the corresponding source module."
    ],

    "media/notebooks/silver/04_flyers.py": [
        "Executes the Flyers Bronze-to-Silver cleaning and transformation",
        "pipeline by calling the corresponding source module."
    ],

    "media/notebooks/silver/05_tv.py": [
        "Executes the TV Bronze-to-Silver cleaning and transformation",
        "pipeline by calling the corresponding source module."
    ],

    "media/notebooks/silver/06_radio.py": [
        "Executes the Radio Bronze-to-Silver cleaning and transformation",
        "pipeline by calling the corresponding source module."
    ],

    "media/notebooks/silver/07_consolidation.py": [
        "Executes the consolidation of all six cleaned Silver Delta tables",
        "into a common media dataset."
    ],

    "media/notebooks/silver/08_weekly_aggregation.py": [
        "Executes fiscal weekly aggregation of standardized media data.",
        "Verifies that financial totals are preserved during aggregation."
    ],

    "media/notebooks/silver/09_geography_media_combination.py": [
        "Executes geography-media integration and approved allocation",
        "of aggregated media values to individual stores."
    ],

    # =====================================================
    # MEDIA NOTEBOOKS - GOLD AND MONITORING
    # =====================================================

    "media/notebooks/gold/01_final_mmm_dataset.py": [
        "Executes final MMM dataset preparation and business validation.",
        "Performs reconciliation and publishes the Gold Delta table."
    ],

    "media/notebooks/monitoring/01_pipeline_monitoring.py": [
        "Monitors pipeline execution using audit, quarantine and",
        "reconciliation results. Displays execution status, processing",
        "duration, quality metrics and financial discrepancies."
    ],

    "media/notebooks/media_pipeline.py": [
        "Acts as the main execution entry point for the media pipeline.",
        "Coordinates Bronze, Silver and Gold processing, validation",
        "and export in the required dependency order."
    ],

    # =====================================================
    # GEOGRAPHY UTILITIES
    # =====================================================

    "geography/utils/audit.py": [
        "Defines the audit table schema and creates the ingestion audit table.",
        "Writes audit records for each ingested file.",
        "Tracks file status, timestamp and job run ID."
    ],

    "geography/utils/geography_utils.py": [
        "Contains reusable Geography utility functions.",
        "Supports Geography data processing and common operations.",
        "Can be imported by Geography notebooks and scripts."
    ],

    # =====================================================
    # GEOGRAPHY BRONZE
    # =====================================================

    "geography/bronze/ingest_geography.py": [
        "Reads five source CSV files from ADLS Gen2 and checks their availability.",
        "Copies the original CSV files into the Bronze Volume.",
        "Records ingestion details in the audit table."
    ],

    # =====================================================
    # GEOGRAPHY SILVER SQL
    # =====================================================

    "geography/silver/sql/01_reference_data_cleaning.sql": [
        "Reads five original CSV files from the Bronze Volume.",
        "Cleans and standardizes source columns, including whitespace,",
        "province codes and FSA values. Creates five managed Silver Delta tables."
    ],

    "geography/silver/sql/02_fsa_population.sql": [
        "Prepares FSA-level population information using cleaned Geography",
        "reference data. Performs the required population transformations",
        "and produces data for store population allocation."
    ],

    "geography/silver/sql/03_store_population_allocation.sql": [
        "Maps stores to their corresponding FSAs and applies population",
        "allocation logic. Derives population values at store level",
        "and prepares store-level population data."
    ],

    "geography/silver/sql/04_province_population_weight.sql": [
        "Calculates province-level population weights using processed",
        "population information. Prepares weights for population allocation",
        "and supports downstream Geography processing."
    ],

    # =====================================================
    # GEOGRAPHY GOLD SQL
    # =====================================================

    "geography/gold/sql/01_gold_store_population.sql": [
        "Combines the required processed Geography datasets.",
        "Prepares the final store-level population output and selects",
        "the required Gold columns. Creates gold_store_population as a managed Delta table."
    ],

    # =====================================================
    # GEOGRAPHY VALIDATION AND EXPORT
    # =====================================================

    "geography/validation/data_quality_validation.py": [
        "Validates record counts and duplicate store IDs.",
        "Checks null and non-positive values and validates rescued data.",
        "Performs FSA population reconciliation."
    ],

    "geography/export/export_gold_to_adls.py": [
        "Reads the final Gold Delta table and counts records before export.",
        "Generates a unique timestamped output folder.",
        "Exports the Gold dataset as CSV to ADLS Gen2."
    ],

    # =====================================================
    # GEOGRAPHY NOTEBOOKS
    # =====================================================

    "geography/notebooks/run_geography_tests.py": [
        "Imports the Pytest framework and executes Geography integration tests.",
        "Executes Geography end-to-end tests.",
        "Raises an exception if any test fails."
    ],
    
    
    # =====================================================
    # GEOGRAPHY CONFIGURATION
    # =====================================================

    "config/geography.yml": [
        "Stores configuration settings used by the Geography pipeline.",
        "Provides configuration values required for Geography processing.",
        "Specific settings are maintained in this YAML file."
    ],

    # =====================================================
    # GEOGRAPHY PACKAGE
    # =====================================================

    "geography/bronze/__init__.py": [
        "Initializes the Geography Bronze directory as a Python package.",
        "Supports importing Geography ingestion modules",
        "into other Python files and notebooks."
    ],

    # =====================================================
    # INTEGRATION TESTS
    # =====================================================

    "tests/integration/test_geography_pipeline.py": [
        "Contains integration tests for the Geography pipeline.",
        "Checks interactions between Geography processing components",
        "and verifies that the integrated workflow behaves as expected."
    ],

    "tests/integration/test_media_pipeline.py": [
        "Contains integration tests for the Media pipeline.",
        "Checks interactions between Media processing components",
        "and verifies that the integrated workflow behaves as expected."
    ],

    # =====================================================
    # END-TO-END TESTS
    # =====================================================

    "tests/end_to_end/test_geography_e2e.py": [
        "Contains end-to-end tests for the Geography workflow.",
        "Verifies the complete Geography processing flow",
        "from ingestion through final output."
    ],

    "tests/end_to_end/test_media_e2e.py": [
        "Contains end-to-end tests for the Media workflow.",
        "Verifies the complete Media processing flow",
        "from raw ingestion through the final MMM dataset."
    ],

}


def add_description(file_path, lines):
    """Replace the entire file content with its assigned description."""

    if file_path.suffix == ".py":
        header = "# FILE PURPOSE:\n"
        header += "\n".join(f"# {line}" for line in lines)

    elif file_path.suffix == ".sql":
        header = "-- FILE PURPOSE:\n"
        header += "\n".join(f"-- {line}" for line in lines)

    elif file_path.suffix in (".yml", ".yaml"):
        header = "# FILE PURPOSE:\n"
        header += "\n".join(f"# {line}" for line in lines)

    else:
        print(f"Skipped (unsupported file type): {file_path}")
        return

    # WARNING: This replaces everything currently in the file.
    file_path.write_text(header + "\n", encoding="utf-8")

    print(f"Overwritten: {file_path}")


def main():
    processed = 0
    missing = []

    for relative_path, description in DESCRIPTIONS.items():
        file_path = ROOT / relative_path

        if not file_path.exists():
            missing.append(relative_path)
            continue

        add_description(file_path, description)
        processed += 1

    print("\nDescription processing completed.")
    print(f"Files found and overwritten: {processed}")

    if missing:
        print("\nFiles not found (check your repository structure):")
        for item in missing:
            print(f"  - {item}")


if __name__ == "__main__":
    main()
