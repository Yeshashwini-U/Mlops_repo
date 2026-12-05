
# Databricks notebook source

"""
PURPOSE:
Clean the four Geography source CSV files and store the
processed data as Silver Delta tables.

INPUT:
1. PROVINCE.csv
2. CITY.csv
3. FSA.csv
4. STORE MASTER.csv

PROCESSING:
1. Read original CSV files directly from ADLS.
2. Remove unnecessary spaces.
3. Convert population, dwelling and store-size fields to numeric.
4. Validate missing values and duplicate business keys.
5. Standardize FSA codes.
6. Prepare store city and province information.
7. Save four cleaned Silver Delta tables.

OUTPUT:
silver.province_clean
silver.city_clean
silver.city_fsa_clean
silver.store_master_clean

IMPORTANT:
Original CSV files are not modified.
Bronze Delta tables are not required.
"""

from pyspark.sql import functions as F

from utils.logger import get_logger
from utils.audit import write_audit


# ---------------------------------------------------------
# STEP 1: RECEIVE JOB PARAMETERS
# ---------------------------------------------------------

for name in [
    "catalog",
    "province_path",
    "city_path",
    "city_fsa_path",
    "store_master_path"
]:
    dbutils.widgets.text(name, "")

catalog = dbutils.widgets.get("catalog")

source_paths = {
    "province": dbutils.widgets.get("province_path"),
    "city": dbutils.widgets.get("city_path"),
    "city_fsa": dbutils.widgets.get("city_fsa_path"),
    "store_master": dbutils.widgets.get("store_master_path")
}

logger = get_logger(
    "geography", "silver", "reference_data_cleaning"
)


# ---------------------------------------------------------
# STEP 2: READ THE ORIGINAL CSV FILES
# ---------------------------------------------------------

def read_csv(path):
    """Read the CSV without changing its original data types."""

    df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "false")
        .csv(path)
    )

    # Remove extra spaces from column names.
    return df.toDF(*[name.strip() for name in df.columns])


# ---------------------------------------------------------
# STEP 3: CLEAN AND VALIDATE SOURCE DATA
# ---------------------------------------------------------

def clean_source(name, required_columns, numeric_columns, keys):
    """Clean one CSV and validate mandatory fields."""

    df = read_csv(source_paths[name])

    # Ensure all required columns exist.
    missing = set(required_columns) - set(df.columns)

    if missing:
        raise ValueError(
            f"{name}: missing columns {sorted(missing)}"
        )

    # Remove surrounding spaces from string values.
    for column in df.columns:
        df = df.withColumn(
            column,
            F.trim(F.col(column))
        )

    # Standardize FSA values before checking duplicates.
    if name == "city_fsa":
        df = df.withColumn(
            "fsa_code", F.upper(F.col("fsa_code"))
        )

    if name == "store_master":
        df = df.withColumn(
            "fsa", F.upper(F.col("fsa"))
        )

    # Convert numeric fields needed for calculations.
    for column in numeric_columns:
        df = df.withColumn(
            column,
            F.col(column).cast("double")
        )

        invalid = (
            F.col(column).isNull()
            | F.isnan(F.col(column))
            | (F.col(column) < 0)
        )

        if df.filter(invalid).limit(1).count():
            raise ValueError(
                f"{name}: invalid values in {column}"
            )

    # Check for null or blank business keys.
    for key in keys:
        invalid = (
            F.col(key).isNull()
            | (F.col(key) == "")
        )

        if df.filter(invalid).limit(1).count():
            raise ValueError(
                f"{name}: missing values in {key}"
            )

    # Reject duplicate business-key combinations.
    duplicates = (
        df.groupBy(*keys)
        .count()
        .filter(F.col("count") > 1)
    )

    if duplicates.limit(1).count():
        raise ValueError(
            f"{name}: duplicate business keys found"
        )

    if df.limit(1).count() == 0:
        raise ValueError(f"{name}: source CSV is empty")

    logger.info("%s cleaning completed", name)

    return df


# ---------------------------------------------------------
# STEP 4: EXECUTE CLEANING
# ---------------------------------------------------------

try:
    logger.info("Reference data cleaning started")

    # Validate required Job parameters.
    if not catalog or any(
        not path for path in source_paths.values()
    ):
        raise ValueError(
            "Catalog and all source paths are required"
        )

    # Clean Province reference data.
    province = clean_source(
        "province",
        ["province_id", "province_name", "population_count"],
        ["population_count"],
        ["province_id"]
    )

    # Clean City reference data.
    city = clean_source(
        "city",
        ["city_id", "city_name", "province_id",
         "occupied_dwellings"],
        ["occupied_dwellings"],
        ["city_id"]
    )

    # Clean City-FSA reference data.
    city_fsa = clean_source(
        "city_fsa",
        ["city_id", "fsa_code", "occupied_dwellings"],
        ["occupied_dwellings"],
        ["city_id", "fsa_code"]
    )

    # Clean Store Master.
    # City is handled separately because the source CSV
    # previously failed the city-column validation.
    stores = clean_source(
        "store_master",
        ["store_id", "fsa", "store_size"],
        ["store_size"],
        ["store_id"]
    )


    # -----------------------------------------------------
    # STEP 5: PREPARE STORE GEOGRAPHY
    # -----------------------------------------------------

    # Join City-FSA mappings with City and Province.
    # This helps identify the geographic information
    # associated with each FSA.

    geography = (
        city_fsa.select("city_id", "fsa_code")
        .join(
            city.select(
                "city_id", "city_name", "province_id"
            ),
            "city_id"
        )
        .join(
            province.select(
                "province_id", "province_name"
            ),
            "province_id"
        )
    )

    # An FSA may belong to multiple cities.
    # Province must be unique for each FSA.
    fsa_lookup = (
        geography.groupBy("fsa_code")
        .agg(
            F.countDistinct("city_id").alias("city_count"),
            F.first("city_name").alias("mapped_city"),
            F.countDistinct("province_id").alias("province_count"),
            F.first("province_name").alias("mapped_province")
        )
    )

    # Attach the geographic lookup to each store.
    stores = (
        stores.join(
            fsa_lookup,
            stores.fsa == fsa_lookup.fsa_code,
            "left"
        )
        .drop("fsa_code")
    )

    # Every store FSA must map to exactly one province.
    invalid_province = (
        F.col("province_count").isNull()
        | (F.col("province_count") != 1)
    )

    if stores.filter(invalid_province).limit(1).count():
        raise ValueError(
            "Some stores cannot be mapped to one province"
        )

    # Use an existing city field if available.
    # Otherwise derive it only when the FSA has one city.
    city_column = next(
        (
            name for name in [
                "city", "city_name", "store_city"
            ]
            if name in stores.columns
        ),
        None
    )

    if city_column:
        stores = stores.withColumn(
            "city", F.col(city_column)
        )

        if stores.filter(
            F.col("city").isNull()
            | (F.trim(F.col("city")) == "")
        ).limit(1).count():
            raise ValueError(
                "Store Master contains missing city values"
            )

    else:
        # A multi-city FSA cannot uniquely identify
        # the city of an individual store.
        if stores.filter(
            F.col("city_count") != 1
        ).limit(1).count():
            raise ValueError(
                "Store city is unavailable for a multi-city FSA. "
                "A verified store-to-city mapping is required."
            )

        stores = stores.withColumn(
            "city", F.col("mapped_city")
        )

    # Standardize the province column for downstream logic.
    stores = stores.withColumn(
        "province", F.col("mapped_province")
    )

    # Remove temporary lookup fields.
    stores = stores.drop(
        "city_count",
        "mapped_city",
        "province_count",
        "mapped_province"
    )


    # -----------------------------------------------------
    # STEP 6: WRITE CLEANED SILVER DELTA TABLES
    # -----------------------------------------------------

    datasets = {
        "province_clean": province,
        "city_clean": city,
        "city_fsa_clean": city_fsa,
        "store_master_clean": stores
    }

    for table_name, df in datasets.items():

        target = f"{catalog}.silver.{table_name}"

        # Silver is stored as Delta.
        # Overwrite replaces the previous cleaned snapshot.
        (
            df.write
            .format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .saveAsTable(target)
        )

        logger.info("Saved Silver table: %s", target)


    # -----------------------------------------------------
    # STEP 7: RECORD SUCCESS
    # -----------------------------------------------------

    write_audit(
        spark,
        f"{catalog}.control.pipeline_audit",
        "geography",
        "silver",
        "reference_data_cleaning",
        "SUCCESS"
    )

    logger.info("Reference data cleaning completed")


except Exception as error:
    logger.exception("Reference data cleaning failed")

    # Record failure without masking the original error.
    if catalog:
        try:
            write_audit(
                spark,
                f"{catalog}.control.pipeline_audit",
                "geography",
                "silver",
                "reference_data_cleaning",
                "FAILED",
                0,
                str(error)
            )
        except Exception:
            logger.exception("Audit write failed")

    raise
