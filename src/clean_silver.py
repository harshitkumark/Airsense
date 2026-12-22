"""Step 2 (Silver): Clean, deduplicate, validate, and MERGE Bronze data into Silver Delta.

Usage:
    python src/clean_silver.py
"""

import json
import logging
from pathlib import Path
from typing import Any

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from spark_session import get_spark_session

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_CONFIG_PATH = PROJECT_ROOT / "config" / "cities.json"

POLLUTANT_COLUMNS = ("pm2_5_ugm3", "pm10_ugm3", "no2_ugm3", "o3_ugm3")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)
logger = logging.getLogger(__name__)


def load_config(config_path: Path = DEFAULT_CONFIG_PATH) -> dict[str, Any]:
    """Read table paths and timezone settings from JSON config."""
    with config_path.open("r", encoding="utf-8") as f:
        return json.load(f)


def is_delta_table(table_path: Path) -> bool:
    """Return True if a Delta table already exists at table_path."""
    return (table_path / "_delta_log").is_dir()


def standardise_bronze(df: DataFrame, default_timezone: str) -> DataFrame:
    """Fix data types and standardise column names from raw Bronze."""
    # Spark 4 runs in ANSI mode by default, so try_to_timestamp / try_cast turn
    # malformed values into NULL (caught by quarantine) instead of crashing.
    raw_city = F.trim(F.col("city").cast("string"))
    raw_time = F.trim(F.col("time").cast("string"))
    tz_col = F.coalesce(F.trim(F.col("timezone").cast("string")), F.lit(default_timezone))

    # Interpret the raw wall-clock string in Asia/Kolkata first, then convert
    # to a true UTC TimestampType for observation_time while keeping local
    # date and hour columns explicit for analytics.
    local_ts_expr = F.try_to_timestamp(raw_time, F.lit("yyyy-MM-dd'T'HH:mm"))
    utc_ts_expr = F.when(
        local_ts_expr.isNotNull(),
        F.to_utc_timestamp(local_ts_expr, tz_col),
    )

    return df.select(
        F.when(raw_city == "", F.lit(None)).otherwise(raw_city).alias("city"),
        F.expr("try_cast(latitude as double)").alias("latitude"),
        F.expr("try_cast(longitude as double)").alias("longitude"),
        tz_col.alias("timezone"),
        raw_time.alias("raw_time"),
        utc_ts_expr.alias("observation_time"),
        F.to_date(local_ts_expr).alias("observation_date"),
        F.hour(local_ts_expr).cast("int").alias("observation_hour"),
        F.expr("try_cast(pm2_5 as double)").alias("pm2_5_ugm3"),
        F.expr("try_cast(pm10 as double)").alias("pm10_ugm3"),
        F.expr("try_cast(nitrogen_dioxide as double)").alias("no2_ugm3"),
        F.expr("try_cast(ozone as double)").alias("o3_ugm3"),
        F.trim(F.col("source").cast("string")).alias("source"),
        F.col("ingestion_time").cast("timestamp").alias("ingestion_time"),
        F.current_timestamp().alias("silver_processed_time"),
    )


def deduplicate_latest(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Keep the latest row per (city, observation_time) using a window function."""
    window_spec = Window.partitionBy("city", "observation_time").orderBy(
        F.col("ingestion_time").desc_nulls_last(),
        # Deterministic tie-breakers if two snapshots share the same timestamp.
        F.col("pm2_5_ugm3").desc_nulls_last(),
        F.col("pm10_ugm3").desc_nulls_last(),
        F.col("no2_ugm3").desc_nulls_last(),
        F.col("o3_ugm3").desc_nulls_last(),
    )
    ranked = df.withColumn("_row_num", F.row_number().over(window_spec))
    latest_df = ranked.filter(F.col("_row_num") == 1).drop("_row_num")
    duplicates_df = ranked.filter(F.col("_row_num") > 1).drop("_row_num")
    return latest_df, duplicates_df


def attach_quality_reasons(df: DataFrame) -> DataFrame:
    """Tag every row with semicolon-separated failure reasons (empty if valid)."""
    reason_checks = [
        F.when(F.col("city").isNull(), F.lit("null_city")),
        F.when(F.col("observation_time").isNull(), F.lit("null_or_invalid_time")),
    ]
    for col_name in POLLUTANT_COLUMNS:
        reason_checks.append(F.when(F.col(col_name).isNull(), F.lit(f"null_{col_name}")))
        reason_checks.append(F.when(F.col(col_name) < 0, F.lit(f"negative_{col_name}")))

    return df.withColumn("quarantine_reason", F.concat_ws(";", *reason_checks))


def find_missing_hours(df: DataFrame) -> DataFrame:
    """Return every expected hourly timestamp missing between each city's min and max."""
    bounds = df.groupBy("city").agg(
        F.min("observation_time").alias("min_ts"),
        F.max("observation_time").alias("max_ts"),
    )
    expected = bounds.select(
        "city",
        F.explode(F.sequence("min_ts", "max_ts", F.expr("INTERVAL 1 HOUR"))).alias(
            "observation_time"
        ),
    )
    actual = df.select("city", "observation_time").distinct()
    return expected.join(actual, on=["city", "observation_time"], how="left_anti")


def merge_into_silver(
    spark: SparkSession,
    valid_df: DataFrame,
    silver_path: Path,
) -> tuple[int, int]:
    """Upsert valid rows into Silver Delta so reruns never create duplicates."""
    silver_path.parent.mkdir(parents=True, exist_ok=True)
    # raw_time is kept in quarantine for debugging, not needed in clean Silver.
    silver_ready = valid_df.drop("raw_time", "quarantine_reason")

    if not is_delta_table(silver_path):
        silver_ready.write.format("delta").mode("overwrite").save(str(silver_path))
        inserted = silver_ready.count()
        return inserted, 0

    delta_table = DeltaTable.forPath(spark, str(silver_path))
    update_cols = {
        col_name: f"source.{col_name}"
        for col_name in silver_ready.columns
        if col_name not in ("city", "observation_time")
    }

    (
        delta_table.alias("target")
        .merge(
            silver_ready.alias("source"),
            "target.city = source.city AND target.observation_time = source.observation_time",
        )
        .whenMatchedUpdate(
            condition="source.ingestion_time > target.ingestion_time",
            set=update_cols,
        )
        .whenNotMatchedInsertAll()
        .execute()
    )

    metrics = (
        delta_table.history(1)
        .select("operationMetrics")
        .collect()[0]["operationMetrics"]
    )
    inserted = int(metrics.get("numTargetRowsInserted", 0))
    updated = int(metrics.get("numTargetRowsUpdated", 0))
    return inserted, updated


def merge_into_quarantine(
    spark: SparkSession,
    rejected_df: DataFrame,
    quarantine_path: Path,
) -> int:
    """Save bad rows with their reason, avoiding duplicates on reruns."""
    quarantine_path.parent.mkdir(parents=True, exist_ok=True)
    quarantine_ready = rejected_df.withColumn("quarantined_at", F.current_timestamp())
    quarantine_count = quarantine_ready.count()

    if not is_delta_table(quarantine_path):
        # Always create the quarantine Delta table so downstream queries can read it.
        quarantine_ready.write.format("delta").mode("overwrite").save(str(quarantine_path))
        return quarantine_count

    if quarantine_count == 0:
        return 0

    delta_table = DeltaTable.forPath(spark, str(quarantine_path))
    # Null-safe equality (<=>) prevents duplicate quarantine rows even when
    # city or raw_time is NULL.
    condition = (
        "target.city <=> source.city "
        "AND target.raw_time <=> source.raw_time "
        "AND target.ingestion_time <=> source.ingestion_time "
        "AND target.quarantine_reason <=> source.quarantine_reason"
    )
    (
        delta_table.alias("target")
        .merge(quarantine_ready.alias("source"), condition)
        .whenNotMatchedInsertAll()
        .execute()
    )

    metrics = (
        delta_table.history(1)
        .select("operationMetrics")
        .collect()[0]["operationMetrics"]
    )
    return int(metrics.get("numTargetRowsInserted", 0))


def clean_silver(
    config_path: Path = DEFAULT_CONFIG_PATH,
    bronze_path: Path | None = None,
    silver_path: Path | None = None,
    quarantine_path: Path | None = None,
    spark: SparkSession | None = None,
) -> dict[str, Any]:
    """Run Bronze -> Silver cleaning pipeline and return summary counts."""
    config = load_config(config_path)
    bronze_dir = bronze_path or (PROJECT_ROOT / config["bronze_table_path"])
    silver_dir = silver_path or (PROJECT_ROOT / config["silver_table_path"])
    quarantine_dir = quarantine_path or (PROJECT_ROOT / config["quarantine_table_path"])

    owns_spark = spark is None
    if spark is None:
        spark = get_spark_session("AirSense-Silver-Cleaning")

    try:
        bronze_df = spark.read.format("delta").load(str(bronze_dir))
        rows_read = bronze_df.count()
        logger.info("Read %d rows from Bronze (%s)", rows_read, bronze_dir)

        std_df = standardise_bronze(bronze_df, default_timezone=config["timezone"]).cache()

        # Route rows with null/invalid keys straight to quarantine so unrelated
        # bad rows never collapse together during window deduplication.
        bad_key_df = std_df.filter(
            F.col("city").isNull() | F.col("observation_time").isNull()
        )
        valid_key_df = std_df.filter(
            F.col("city").isNotNull() & F.col("observation_time").isNotNull()
        )

        deduped_df, duplicates_df = deduplicate_latest(valid_key_df)
        duplicates_dropped = duplicates_df.count()

        # Run null and negative-value checks on both bad-key and deduplicated rows.
        checked_bad_keys = attach_quality_reasons(bad_key_df)
        checked_deduped = attach_quality_reasons(deduped_df)

        valid_df = checked_deduped.filter(F.col("quarantine_reason") == "").cache()
        rejected_df = checked_bad_keys.unionByName(
            checked_deduped.filter(F.col("quarantine_reason") != "")
        ).cache()

        rows_valid = valid_df.count()
        rows_rejected = rejected_df.count()

        # Check for missing hours across valid Silver records per city.
        missing_hours_df = find_missing_hours(valid_df).cache()
        missing_hours_total = missing_hours_df.count()

        # Merge valid rows into Silver and bad rows into quarantine.
        silver_inserted, silver_updated = merge_into_silver(spark, valid_df, silver_dir)
        quarantine_inserted = merge_into_quarantine(spark, rejected_df, quarantine_dir)

        # Print clear summary counts for pipeline logs and interviews.
        print("\n=== Silver Cleaning Summary ===")
        print(f"Rows read from Bronze       : {rows_read}")
        print(f"Duplicates dropped (window) : {duplicates_dropped}")
        print(f"Rows valid (ready to merge) : {rows_valid}")
        print(f"Rows written to Silver      : {silver_inserted} inserted, {silver_updated} updated")
        print(f"Rows rejected (quarantine)  : {rows_rejected} ({quarantine_inserted} newly added)")
        print(f"Missing hours detected      : {missing_hours_total}")

        if rows_rejected > 0:
            print("\n=== Quarantine Breakdown by Reason ===")
            rejected_df.groupBy("quarantine_reason").count().orderBy(
                F.desc("count")
            ).show(truncate=False)

        if missing_hours_total > 0:
            print("\n=== Sample Missing Hours ===")
            missing_hours_df.orderBy("city", "observation_time").show(20, truncate=False)

        # Verify total Silver row count after MERGE.
        silver_total = spark.read.format("delta").load(str(silver_dir)).count()
        print(f"Total rows in Silver table  : {silver_total}\n")

        summary = {
            "rows_read": rows_read,
            "duplicates_dropped": duplicates_dropped,
            "rows_valid": rows_valid,
            "silver_inserted": silver_inserted,
            "silver_updated": silver_updated,
            "rows_rejected": rows_rejected,
            "quarantine_inserted": quarantine_inserted,
            "missing_hours": missing_hours_total,
            "silver_total": silver_total,
        }

        missing_hours_df.unpersist()
        rejected_df.unpersist()
        valid_df.unpersist()
        std_df.unpersist()
        return summary

    finally:
        if owns_spark:
            spark.stop()


if __name__ == "__main__":
    clean_silver()
