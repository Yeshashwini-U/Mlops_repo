"""
PURPOSE:
    Allocate complete weekly media spend to eligible stores
    and publish the Gold star schema as external Delta tables.

INPUTS:
    1. Consolidated weekly media spend.
    2. Geography store weights CSV.
    3. Cleaned Geography store master.
    4. Campaign master reference table.
    5. Fiscal calendar and monthly ingestion tracker.

OUTPUTS:
    1. store_spend_allocation
    2. dim_store
    3. dim_calendar
    4. dim_platform
    5. dim_campaign
    6. fact_weekly_store_media_spend

PROCESSING:
    1. Identify affected complete fiscal weeks.
    2. Allocate weekly spend using existing store weights.
    3. Reconcile allocated spend against original spend.
    4. Insert or update dimension records.
    5. Preserve original campaign IDs as an ARRAY<STRING>.
    6. Populate fact records without splitting campaign spend.
    7. Preserve unaffected historical fact records.
    8. Update processing status only after successful publication.

    Campaign IDs are exploded only for dimension population.
    Fact spend is never exploded or split across campaigns.

STORAGE:
    All Gold outputs are external Delta tables.
    Each table has a separate ADLS storage directory.

LOGGING AND AUDITING:
    Log important processing operations and reconciliation.
    Audit the final success or failure of the task.

EXECUTION:
    Run with a single MASTER writer.
    Full reallocation is optional when Geography weights change.
"""

import argparse
from functools import reduce
from pathlib import Path

import yaml
from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from media.src.gold.weekly_aggregation import (
    SOURCE_IDS,
    GOLD_READY,
    identify_complete_weeks,
    replace_weekly_rows,
    set_processing_status,
)
from utils.audit import write_audit
from utils.logger import get_logger


PIPELINE = "media"
LAYER = "gold"
TASK = "allocate_weekly_spend"

WEEKLY_KEYS = (
    "media_platform",
    "fiscal_year",
    "fiscal_week",
    "week_start",
    "week_end",
    "province",
    "banner",
    "campaign_id",
)

JOIN_KEYS = (
    "_province_key",
    "_banner_key",
)

FACT_KEYS = (
    "store_id_FK",
    "week_id_FK",
    "platform_id_FK",
)

MEDIA_CONFIG = (
    Path(__file__).resolve().parents[3]
    / "config"
    / "media.yml"
)


def allocate_weekly_spend(
    media: DataFrame,
    geography: DataFrame,
) -> DataFrame:
    """Allocate weekly spend to stores and preserve exact cents."""

    media = media.select(
        *WEEKLY_KEYS,
        "weekly_spend_cad",
        F.lower(F.trim("province")).alias("_province_key"),
        F.lower(F.trim("banner")).alias("_banner_key"),
        (F.col("weekly_spend_cad") * 100)
        .cast("decimal(18,0)")
        .alias("_cents"),
    )

    stores = geography.select(
        "store_id",
        F.lower(F.trim("province_name")).alias("_province_key"),
        F.lower(F.trim("banner")).alias("_banner_key"),
        (F.col("store_weight").cast("decimal(18,9)") * 1000000000)
        .cast("decimal(18,0)")
        .alias("_weight"),
    )

    if stores.isEmpty():
        raise ValueError("Geography input must contain rows")

    if media.filter(
        F.col("_cents").isNull()
        | (F.col("_cents") < 0)
        | (F.col("weekly_spend_cad") != F.col("_cents") / 100)
    ).take(1):
        raise ValueError(
            "Weekly spend must be nonnegative and expressed in whole cents"
        )

    if stores.filter(
        F.col("store_id").isNull()
        | (F.trim("store_id") == "")
        | F.col("_weight").isNull()
        | (F.col("_weight") <= 0)
        | F.col("_province_key").isNull()
        | (F.col("_province_key") == "")
        | F.col("_banner_key").isNull()
        | (F.col("_banner_key") == "")
    ).take(1):
        raise ValueError(
            "Every store requires an ID, province, banner and positive weight"
        )

    if stores.groupBy("store_id").count().filter("count > 1").take(1):
        raise ValueError("Geography contains duplicate store IDs")

    if media.groupBy(*WEEKLY_KEYS).count().filter("count > 1").take(1):
        raise ValueError("Media contains duplicate weekly keys")

    # Identify province-banner combinations without eligible stores.
    unmatched = (
        media.join(
            stores.select(*JOIN_KEYS).distinct(),
            list(JOIN_KEYS),
            "left_anti",
        )
        .groupBy("province", "banner")
        .agg(
            F.count("*").alias("weekly_rows"),
            F.sum("weekly_spend_cad").alias("spend_cad"),
        )
        .orderBy(F.desc("spend_cad"), "province", "banner")
        .take(10)
    )

    if unmatched:
        raise ValueError(
            f"Weekly spend has no eligible stores: {unmatched}"
        )

    group = Window.partitionBy(*JOIN_KEYS)
    weekly_row = Window.partitionBy(*WEEKLY_KEYS)

    remainder_order = weekly_row.orderBy(
        F.desc("_remainder"),
        "store_id",
    )

    stores = stores.withColumn(
        "_weight_total",
        F.sum("_weight").over(group),
    )

    allocation = (
        media.join(stores, list(JOIN_KEYS), "inner")
        .withColumn(
            "_numerator",
            F.col("_cents") * F.col("_weight"),
        )
        .withColumn(
            "_base_cents",
            F.expr("_numerator DIV _weight_total"),
        )
        .withColumn(
            "_remainder",
            F.expr("_numerator % _weight_total"),
        )
        .withColumn(
            "_unassigned",
            F.col("_cents") - F.sum("_base_cents").over(weekly_row),
        )
        .withColumn(
            "_rank",
            F.row_number().over(remainder_order),
        )
    )

    # Allocate remaining cents using the largest remainder method.
    store_cents = F.col("_base_cents") + F.when(
        F.col("_rank") <= F.col("_unassigned"),
        1,
    ).otherwise(0)

    return allocation.select(
        *WEEKLY_KEYS,
        "store_id",
        "weekly_spend_cad",
        (store_cents / F.lit("100").cast("decimal(3,0)"))
        .cast("decimal(20,2)")
        .alias("allocated_spend_cad"),
    )


def ensure_delta_table(spark, table, root, schema_df):
    """Create an external Delta table if it does not exist."""

    path = f"{root.rstrip('/')}/{table.rsplit('.', 1)[-1]}"

    if not spark.catalog.tableExists(table):
        (
            schema_df.limit(0)
            .write.format("delta")
            .option("path", path)
            .mode("errorifexists")
            .saveAsTable(table)
        )

    if spark.catalog.getTable(table).tableType.upper() != "EXTERNAL":
        raise ValueError(f"{table} must be an external table")

    delta = DeltaTable.forName(spark, table)

    if delta.detail().first()["location"].rstrip("/") != path:
        raise ValueError(f"Unexpected Delta location for {table}")

    return delta


def upsert_dimension(
    spark,
    rows,
    table,
    root,
    keys,
    surrogate,
    logger,
):
    """Insert new dimension members and preserve existing keys."""

    rows = rows.distinct()

    if rows.groupBy(*keys).count().filter("count > 1").take(1):
        raise ValueError(f"Conflicting dimension members: {table}")

    schema_df = rows.withColumn(
        surrogate,
        F.lit(None).cast("int"),
    ).select(surrogate, *rows.columns)

    delta = ensure_delta_table(
        spark,
        table,
        root,
        schema_df,
    )

    existing = delta.toDF().select(*keys, surrogate)

    # Assign surrogate keys only to new dimension records.
    highest_id = existing.agg(
        F.max(surrogate)
    ).first()[0] or 0

    new_members = (
        rows.join(
            existing.select(*keys),
            list(keys),
            "left_anti",
        )
        .withColumn(
            surrogate,
            (
                F.lit(highest_id)
                + F.row_number().over(Window.orderBy(*keys))
            ).cast("int"),
        )
    )

    old_members = rows.join(
        existing,
        list(keys),
        "inner",
    )

    incoming = old_members.unionByName(new_members).cache()

    try:
        incoming.count()

        condition = " AND ".join(
            f"t.`{key}` = s.`{key}`"
            for key in keys
        )

        updates = {
            name: f"s.`{name}`"
            for name in rows.columns
            if name not in keys
        }

        merge = delta.alias("t").merge(
            incoming.alias("s"),
            condition,
        )

        if updates:
            merge = merge.whenMatchedUpdate(set=updates)

        merge.whenNotMatchedInsertAll().execute()

    finally:
        incoming.unpersist()

    logger.info("Dimension updated: %s", table)

    return spark.table(table)


def campaign_id_array():
    """Convert combined campaign IDs into an array of strings."""

    ids = F.split(
        F.coalesce(F.col("campaign_id"), F.lit("")),
        ",",
    )

    return F.array_sort(
        F.array_distinct(
            F.filter(
                F.transform(ids, lambda value: F.trim(value)),
                lambda value: value != "",
            )
        )
    )


def populate_dimensions(
    spark,
    args,
    allocated,
    geography,
    logger,
):
    """Populate the four Gold dimension tables."""

    schema = args.output_table.rsplit(".", 1)[0]
    root = args.gold_delta_path

    # DIM_STORE
    stores = geography.select(
        F.col("store_id").cast("string").alias("store_id"),
        F.col("banner").alias("banner_name"),
        F.col("fsa").alias("fsa_code"),
        "city_name",
        "province_name",
    )

    master = spark.table(args.store_master_table)

    if "store_status" in master.columns:
        statuses = master.select(
            F.col("store_id").cast("string"),
            F.col("store_status").cast("string"),
        )

        stores = stores.join(
            statuses.distinct(),
            "store_id",
            "left",
        )

    else:
        stores = stores.withColumn(
            "store_status",
            F.lit(None).cast("string"),
        )

        logger.warning(
            "Store master has no store_status; leaving it NULL"
        )

    dim_store = upsert_dimension(
        spark,
        stores,
        f"{schema}.dim_store",
        root,
        ("store_id",),
        "store_id_SK",
        logger,
    )

    # DIM_CALENDAR
    calendar = spark.table(args.calendar_table).select(
        F.col("week_start").cast("date").alias("week_start_date"),
        F.col("week_end").cast("date").alias("week_end_date"),
        F.col("fiscal_week").cast("int").alias("week_no"),
        F.col("fiscal_year").cast("int").alias("fiscal_year"),
    ).distinct()

    dim_calendar = upsert_dimension(
        spark,
        calendar,
        f"{schema}.dim_calendar",
        root,
        ("week_start_date",),
        "week_id_SK",
        logger,
    )

    # DIM_PLATFORM
    with MEDIA_CONFIG.open(encoding="utf-8") as config_file:
        categories = yaml.safe_load(config_file)[
            "gold_modeling"
        ]["platform_categories"]

    platforms = spark.createDataFrame(
        sorted(categories.items()),
        "platform_name STRING, platform_category STRING",
    )

    dim_platform = upsert_dimension(
        spark,
        platforms,
        f"{schema}.dim_platform",
        root,
        ("platform_name",),
        "platform_id_SK",
        logger,
    )

    # DIM_CAMPAIGN
    names = spark.table(args.campaign_table).select(
        F.trim("campaign_id").alias("source_campaign_id"),
        F.trim("campaign_name").alias("campaign_name"),
    ).distinct()

    # Explode only campaign IDs for the dimension.
    # Spend is not included in this transformation.
    campaigns = (
        allocated.select(
            F.col("media_platform").alias("platform_name"),
            F.explode(campaign_id_array()).alias("source_campaign_id"),
        )
        .distinct()
        .join(
            dim_platform.select("platform_name", "platform_id_SK"),
            "platform_name",
            "left",
        )
        .join(
            names,
            "source_campaign_id",
            "left",
        )
        .select(
            "source_campaign_id",
            F.col("platform_id_SK").alias("platform_id_FK"),
            "campaign_name",
        )
    )

    if campaigns.filter(
        F.col("platform_id_FK").isNull()
        | F.col("campaign_name").isNull()
    ).take(1):
        raise ValueError(
            "Campaign or platform is missing from reference data"
        )

    upsert_dimension(
        spark,
        campaigns,
        f"{schema}.dim_campaign",
        root,
        ("platform_id_FK", "source_campaign_id"),
        "campaign_id_SK",
        logger,
    )

    return dim_store, dim_calendar, dim_platform


def metrics(df, amount):
    """Return row count and total spend for reconciliation."""

    row = df.agg(
        F.count("*").alias("rows"),
        F.sum(amount).alias("spend"),
    ).first()

    return row["rows"], row["spend"] or 0


def populate_fact(
    spark,
    args,
    allocated,
    dimensions,
    weeks,
    logger,
):
    """Populate weekly fact records without splitting campaign spend."""

    stores, calendar, platforms = dimensions

    schema = args.output_table.rsplit(".", 1)[0]
    fact_table = f"{schema}.fact_weekly_store_media_spend"

    # Resolve dimension keys without exploding individual campaigns.
    fact = (
        allocated.join(
            stores.select("store_id", "store_id_SK"),
            "store_id",
            "left",
        )
        .join(
            calendar.select(
                F.col("week_start_date").alias("week_start"),
                "week_id_SK",
            ),
            "week_start",
            "left",
        )
        .join(
            platforms.select(
                F.col("platform_name").alias("media_platform"),
                "platform_id_SK",
            ),
            "media_platform",
            "left",
        )
        .withColumnRenamed(
            "platform_id_SK",
            "platform_id_FK",
        )
        .select(
            F.col("store_id_SK").alias("store_id_FK"),
            F.col("week_id_SK").alias("week_id_FK"),
            "platform_id_FK",
            campaign_id_array().alias("campaign_ids"),
            F.col("allocated_spend_cad")
            .cast("decimal(20,2)")
            .alias("spend_amount"),
            F.lit("CAD").alias("currency_code"),
        )
        .withColumn(
            "spend_id_SK",
            F.xxhash64(*FACT_KEYS),
        )
        .select(
            "spend_id_SK",
            *FACT_KEYS,
            "campaign_ids",
            "spend_amount",
            "currency_code",
        )
        .cache()
    )

    try:
        expected = metrics(
            allocated,
            "allocated_spend_cad",
        )

        # Ensure required dimension keys were resolved.
        if fact.filter(
            reduce(
                lambda a, b: a | b,
                (F.col(key).isNull() for key in FACT_KEYS),
            )
        ).take(1):
            raise ValueError("Some dimension keys could not be resolved")

        if metrics(fact, "spend_amount") != expected:
            raise ValueError("Fact transformation changed allocated spend or row count")

        if fact.groupBy("spend_id_SK").count().filter("count > 1").take(1):
            raise ValueError(
                "Duplicate store/week/platform fact or spend ID collision"
            )

        delta = ensure_delta_table(
            spark,
            fact_table,
            args.gold_delta_path,
            fact,
        )

        # Protect against a hash collision with an existing fact.
        collision = (
            fact.alias("s")
            .join(delta.toDF().alias("t"), "spend_id_SK", "inner")
            .filter(
                reduce(
                    lambda a, b: a | b,
                    (
                        F.col(f"s.{key}") != F.col(f"t.{key}")
                        for key in FACT_KEYS
                    ),
                )
            )
        )

        if collision.take(1):
            raise ValueError("Spend ID collision with existing fact")

        condition = " AND ".join(
            f"t.{key} = s.{key}"
            for key in FACT_KEYS
        )

        merge = (
            delta.alias("t")
            .merge(fact.alias("s"), condition)
            .whenMatchedUpdate(
                set={
                    "campaign_ids": "s.campaign_ids",
                    "spend_amount": "s.spend_amount",
                    "currency_code": "s.currency_code",
                }
            )
            .whenNotMatchedInsertAll()
        )

        # Replace only affected fiscal weeks.
        # Full scope is used for the initial historical load
        # or an explicitly requested full reallocation.
        if weeks is None:
            merge.whenNotMatchedBySourceDelete().execute()

            saved = spark.table(fact_table)

        else:
            week_ids = [
                row.week_id_SK
                for row in calendar.filter(
                    F.col("week_start_date").isin(*weeks)
                ).select("week_id_SK").collect()
            ]

            if len(week_ids) != len(weeks):
                raise ValueError("Affected weeks missing from dim_calendar")

            merge.whenNotMatchedBySourceDelete(
                condition=F.col("t.week_id_FK").isin(*week_ids)
            ).execute()

            saved = spark.table(fact_table).filter(
                F.col("week_id_FK").isin(*week_ids)
            )

        if metrics(saved, "spend_amount") != expected:
            raise ValueError("Published fact did not reconcile")

        logger.info(
            "Fact saved: %s; rows=%s; CAD=%s",
            fact_table,
            *expected,
        )

        return expected[0]

    finally:
        fact.unpersist()


def main():

    parser = argparse.ArgumentParser(description=__doc__)

    parser.add_argument("--media-table", required=True)
    parser.add_argument("--geography-path", required=True)
    parser.add_argument("--output-table", required=True)
    parser.add_argument("--gold-delta-path", required=True)
    parser.add_argument("--store-master-table", required=True)
    parser.add_argument("--campaign-table", required=True)

    parser.add_argument(
        "--calendar-table",
        default="test_geo.reference.fiscal_calendar",
    )

    parser.add_argument("--state-table", required=True)
    parser.add_argument("--audit-table")

    parser.add_argument(
        "--full-reallocation",
        action="store_true",
    )

    args = parser.parse_args()

    if args.output_table.lower() == args.media_table.lower():
        parser.error("Choose a separate output table")

    logger = get_logger(PIPELINE, LAYER, TASK)

    spark = SparkSession.builder.appName(
        "Allocate weekly media spend"
    ).getOrCreate()

    try:
        logger.info("Starting incremental Gold spend allocation")

        weeks = identify_complete_weeks(
            spark,
            args.calendar_table,
            args.state_table,
            SOURCE_IDS,
            GOLD_READY,
            "WEEKLY_READY",
        )

        logger.info(
            "Complete affected weeks (%s): %s",
            len(weeks),
            weeks,
        )

        schema = args.output_table.rsplit(".", 1)[0]
        fact_table = f"{schema}.fact_weekly_store_media_spend"

        # Do not overwrite an incompatible existing fact schema.
        if spark.catalog.tableExists(fact_table):
            existing = spark.table(fact_table).schema

            if (
                "campaign_ids" not in existing.names
                or existing["campaign_ids"].dataType.simpleString()
                != "array<string>"
                or "campaign_id_FK" in existing.names
            ):
                raise ValueError(
                    "Existing fact uses another schema; migrate it or use a new Gold target"
                )

        first_fact_load = (
            not spark.catalog.tableExists(fact_table)
            or spark.table(fact_table).isEmpty()
        )

        row_count = 0

        if weeks or args.full_reallocation or (
            first_fact_load
            and spark.catalog.tableExists(args.output_table)
        ):

            geography = (
                spark.read.option("header", "true")
                .csv(args.geography_path)
            )

            if weeks or args.full_reallocation:

                media = spark.table(args.media_table)

                if not args.full_reallocation:
                    media = media.filter(
                        F.col("week_start").isin(*weeks)
                    )

                allocation = allocate_weekly_spend(
                    media,
                    geography,
                ).cache()

                try:
                    # Reconcile every weekly allocation.
                    mismatches = (
                        allocation.groupBy(*WEEKLY_KEYS)
                        .agg(
                            F.sum("allocated_spend_cad").alias("allocated"),
                            F.max("weekly_spend_cad").alias("expected"),
                        )
                        .filter("allocated <> expected")
                        .take(1)
                    )

                    if mismatches:
                        raise ValueError(
                            f"Store allocations did not reconcile: {mismatches[0]}"
                        )

                    logger.info("Store allocation reconciliation passed")

                    replace_weekly_rows(
                        spark,
                        allocation.drop("weekly_spend_cad"),
                        args.output_table,
                        None if args.full_reallocation else weeks,
                        args.gold_delta_path,
                    )

                    logger.info(
                        "Saved intermediate store allocations: %s",
                        args.output_table,
                    )

                finally:
                    allocation.unpersist()

            # Populate all available historical allocations on first load.
            # Subsequent executions process affected complete weeks only.
            scope = (
                None
                if first_fact_load or args.full_reallocation
                else weeks
            )

            allocated = spark.table(args.output_table)

            if scope is not None:
                allocated = allocated.filter(
                    F.col("week_start").isin(*scope)
                )

            dimensions = populate_dimensions(
                spark,
                args,
                allocated,
                geography,
                logger,
            )

            row_count = populate_fact(
                spark,
                args,
                allocated,
                dimensions,
                scope,
                logger,
            )

            message = (
                f"Gold Delta star schema published; "
                f"fact rows written={row_count:,}"
            )

        else:
            message = "No affected complete weeks; allocation skipped"

        # Mark batches successful only after all Gold writes complete.
        set_processing_status(
            spark,
            args.state_table,
            SOURCE_IDS,
            "WEEKLY_READY",
            "SUCCESS",
        )

        logger.info("Monthly processing state updated to SUCCESS")
        logger.info(message)

        if args.audit_table:
            write_audit(
                spark,
                args.audit_table,
                PIPELINE,
                LAYER,
                TASK,
                "SUCCESS",
                row_count,
                message,
            )

    except Exception as error:

        logger.exception("Store allocation or Gold modeling failed")

        if args.audit_table:
            try:
                write_audit(
                    spark,
                    args.audit_table,
                    PIPELINE,
                    LAYER,
                    TASK,
                    "FAILED",
                    0,
                    str(error),
                )

            except Exception:
                logger.exception("Could not write failure audit")

        raise

    finally:
        spark.stop()


if __name__ == "__main__":
    main()