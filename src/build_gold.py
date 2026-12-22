"""Step 3 (Gold): Build star schema Delta tables from Silver with SCD Type 2 on dim_city.

Grain of fact_air_quality: one row per (city, hour, pollutant).

Usage:
    python src/build_gold.py
"""

import json
import logging
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from spark_session import get_spark_session

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_CONFIG_PATH = PROJECT_ROOT / "config" / "cities.json"

DIM_CITY_SCHEMA = StructType([
    StructField("city_key", IntegerType(), nullable=False),
    StructField("city_name", StringType(), nullable=False),
    StructField("state", StringType(), nullable=False),
    StructField("region", StringType(), nullable=False),
    StructField("latitude", DoubleType(), nullable=False),
    StructField("longitude", DoubleType(), nullable=False),
    StructField("timezone", StringType(), nullable=False),
    StructField("monitoring_priority", StringType(), nullable=False),
    StructField("effective_from", TimestampType(), nullable=False),
    StructField("effective_to", TimestampType(), nullable=True),
    StructField("is_current", BooleanType(), nullable=False),
])

DIM_POLLUTANT_SCHEMA = StructType([
    StructField("pollutant_key", IntegerType(), nullable=False),
    StructField("pollutant_code", StringType(), nullable=False),
    StructField("pollutant_name", StringType(), nullable=False),
    StructField("unit", StringType(), nullable=False),
    StructField("category", StringType(), nullable=False),
])

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)
logger = logging.getLogger(__name__)


def load_config(config_path: Path = DEFAULT_CONFIG_PATH) -> dict[str, Any]:
    """Read city metadata, pollutant metadata, and table paths from JSON config."""
    with config_path.open("r", encoding="utf-8") as f:
        return json.load(f)


def is_delta_table(table_path: Path) -> bool:
    """Return True if a Delta table already exists at table_path."""
    return (table_path / "_delta_log").is_dir()


def build_dim_date(silver_df: DataFrame, dim_date_path: Path) -> DataFrame:
    """Build continuous calendar dimension keyed by YYYYMMDD (Asia/Kolkata date)."""
    bounds = silver_df.agg(
        F.min("observation_date").alias("min_date"),
        F.max("observation_date").alias("max_date"),
    ).collect()[0]

    min_date, max_date = bounds["min_date"], bounds["max_date"]
    if min_date is None or max_date is None:
        raise ValueError("Silver table has no dates; cannot build dim_date.")

    date_df = (
        silver_df.sparkSession.sql(
            f"SELECT explode(sequence(DATE '{min_date}', DATE '{max_date}', INTERVAL 1 DAY)) AS full_date"
        )
        .select(
            F.date_format("full_date", "yyyyMMdd").cast("int").alias("date_key"),
            F.col("full_date"),
            F.year("full_date").cast("int").alias("year"),
            F.quarter("full_date").cast("int").alias("quarter"),
            F.month("full_date").cast("int").alias("month"),
            F.date_format("full_date", "MMMM").alias("month_name"),
            F.dayofmonth("full_date").cast("int").alias("day_of_month"),
            # Map Spark's Sun=1..Sat=7 to ISO Mon=1..Sun=7.
            (((F.dayofweek("full_date") + 5) % 7) + 1).cast("int").alias("day_of_week"),
            F.date_format("full_date", "EEEE").alias("day_name"),
            F.dayofweek("full_date").isin(1, 7).alias("is_weekend"),
        )
    )
    date_df.write.format("delta").mode("overwrite").save(str(dim_date_path))
    return date_df.sparkSession.read.format("delta").load(str(dim_date_path))


def build_dim_time(spark: SparkSession, dim_time_path: Path) -> DataFrame:
    """Build 24-hour time dimension keyed by hour_of_day (0..23 IST)."""
    rows = []
    for hour in range(24):
        if hour < 6:
            part_of_day = "Night"
        elif hour < 12:
            part_of_day = "Morning"
        elif hour < 18:
            part_of_day = "Afternoon"
        else:
            part_of_day = "Evening"
        rows.append((hour, hour, f"{hour:02d}:00", part_of_day))

    time_df = spark.createDataFrame(
        rows,
        schema="time_key INT, hour_of_day INT, hour_label STRING, time_of_day STRING",
    )
    time_df.write.format("delta").mode("overwrite").save(str(dim_time_path))
    return spark.read.format("delta").load(str(dim_time_path))


def build_dim_pollutant(
    spark: SparkSession,
    pollutants: list[dict[str, Any]],
    dim_pollutant_path: Path,
) -> DataFrame:
    """Build pollutant dimension from config with integer surrogate keys."""
    rows = [
        (
            int(p["pollutant_key"]),
            p["pollutant_code"],
            p["pollutant_name"],
            p["unit"],
            p["category"],
        )
        for p in pollutants
    ]
    pollutant_df = spark.createDataFrame(rows, schema=DIM_POLLUTANT_SCHEMA)
    pollutant_df.write.format("delta").mode("overwrite").save(str(dim_pollutant_path))
    return spark.read.format("delta").load(str(dim_pollutant_path))


def upsert_dim_city_scd2(
    spark: SparkSession,
    config: dict[str, Any],
    silver_min_time: datetime,
    dim_city_path: Path,
    change_time: datetime | None = None,
) -> tuple[DataFrame, dict[str, int]]:
    """Maintain dim_city using SCD Type 2 on monitoring_priority.

    When a city's monitoring_priority changes in config/cities.json:
      1. The current row is expired (is_current=False, effective_to=change_ts).
      2. A new row is inserted with a new city_key and is_current=True.
    Unchanged cities are left untouched so reruns are idempotent.
    """
    tz_name = config["timezone"]
    effective_ts = change_time or datetime.now(timezone.utc)

    incoming_rows = [
        (
            c["name"],
            c["state"],
            c["region"],
            float(c["latitude"]),
            float(c["longitude"]),
            tz_name,
            c["monitoring_priority"],
        )
        for c in config["cities"]
    ]
    incoming_schema = (
        "city_name STRING, state STRING, region STRING, latitude DOUBLE, "
        "longitude DOUBLE, timezone STRING, monitoring_priority STRING"
    )
    incoming_df = spark.createDataFrame(incoming_rows, schema=incoming_schema)

    if not is_delta_table(dim_city_path):
        # Initial load: backdate effective_from to earliest Silver timestamp so
        # every historical observation falls inside its city's active range.
        w = Window.orderBy("city_name")
        initial_df = (
            incoming_df
            .withColumn("city_key", F.row_number().over(w).cast("int"))
            .withColumn("effective_from", F.lit(silver_min_time).cast("timestamp"))
            .withColumn("effective_to", F.lit(None).cast("timestamp"))
            .withColumn("is_current", F.lit(True))
            .select([f.name for f in DIM_CITY_SCHEMA.fields])
        )
        initial_df.write.format("delta").mode("overwrite").save(str(dim_city_path))
        loaded = spark.read.format("delta").load(str(dim_city_path))
        return loaded, {"inserted": loaded.count(), "expired": 0}

    city_table = DeltaTable.forPath(spark, str(dim_city_path))
    existing_df = spark.read.format("delta").load(str(dim_city_path))
    current_df = existing_df.filter(F.col("is_current"))
    max_key = existing_df.agg(F.coalesce(F.max("city_key"), F.lit(0))).collect()[0][0]

    # Compare incoming config priority against currently active rows.
    compared = (
        incoming_df.alias("inc")
        .join(
            current_df.select("city_name", "city_key", "monitoring_priority").alias("cur"),
            on="city_name",
            how="left",
        )
    )
    changed_cities = compared.filter(
        F.col("cur.city_key").isNotNull()
        & (F.col("inc.monitoring_priority") != F.col("cur.monitoring_priority"))
    )
    new_cities = compared.filter(F.col("cur.city_key").isNull())

    rows_to_insert = (
        changed_cities.select("inc.*")
        .unionByName(new_cities.select("inc.*"))
    )
    insert_count = rows_to_insert.count()
    expire_count = changed_cities.count()

    if insert_count == 0 and expire_count == 0:
        return existing_df, {"inserted": 0, "expired": 0}

    if expire_count > 0:
        expire_keys = changed_cities.select(
            F.col("cur.city_key").alias("city_key")
        )
        (
            city_table.alias("target")
            .merge(expire_keys.alias("src"), "target.city_key = src.city_key")
            .whenMatchedUpdate(
                set={
                    "effective_to": F.lit(effective_ts).cast("timestamp"),
                    "is_current": F.lit(False),
                }
            )
            .execute()
        )

    w = Window.orderBy("city_name")
    new_versions_df = (
        rows_to_insert
        .withColumn("city_key", (F.lit(int(max_key)) + F.row_number().over(w)).cast("int"))
        .withColumn("effective_from", F.lit(effective_ts).cast("timestamp"))
        .withColumn("effective_to", F.lit(None).cast("timestamp"))
        .withColumn("is_current", F.lit(True))
        .select([f.name for f in DIM_CITY_SCHEMA.fields])
    )
    new_versions_df.write.format("delta").mode("append").save(str(dim_city_path))

    return spark.read.format("delta").load(str(dim_city_path)), {
        "inserted": insert_count,
        "expired": expire_count,
    }


def build_fact_air_quality(
    spark: SparkSession,
    silver_df: DataFrame,
    dim_city_df: DataFrame,
    pollutants: list[dict[str, Any]],
    fact_path: Path,
) -> tuple[int, int]:
    """Unpivot Silver to (city, hour, pollutant) grain and MERGE into fact_air_quality."""
    # Map each city observation to the SCD2 dim_city version active at that time.
    joined_city = (
        silver_df.alias("s")
        .join(
            dim_city_df.select(
                "city_key", "city_name", "effective_from", "effective_to"
            ).alias("c"),
            on=(
                (F.col("s.city") == F.col("c.city_name"))
                & (F.col("s.observation_time") >= F.col("c.effective_from"))
                & (
                    F.col("c.effective_to").isNull()
                    | (F.col("s.observation_time") < F.col("c.effective_to"))
                )
            ),
            how="left",
        )
    )

    # Unpivot the 4 wide pollutant columns into 1 row per pollutant.
    stack_entries = ", ".join(
        f"{int(p['pollutant_key'])}, s.{p['silver_column']}"
        for p in pollutants
    )
    stack_expr = f"stack({len(pollutants)}, {stack_entries}) AS (pollutant_key, concentration_ugm3)"

    fact_df = (
        joined_city
        .select(
            F.date_format("s.observation_date", "yyyyMMdd").cast("int").alias("date_key"),
            F.col("s.observation_hour").cast("int").alias("time_key"),
            F.col("c.city_key").cast("int").alias("city_key"),
            F.expr(stack_expr),
            F.col("s.observation_time").alias("observation_time"),
            F.col("s.source").alias("source"),
            F.col("s.ingestion_time").alias("ingestion_time"),
            F.current_timestamp().alias("gold_processed_time"),
        )
        # Deterministic SHA-256 surrogate key from the grain.
        .withColumn(
            "fact_key",
            F.sha2(
                F.concat_ws("|", "date_key", "time_key", "city_key", "pollutant_key"),
                256,
            ),
        )
        .select(
            "fact_key",
            "date_key",
            "time_key",
            "city_key",
            "pollutant_key",
            "observation_time",
            "concentration_ugm3",
            "source",
            "ingestion_time",
            "gold_processed_time",
        )
    )

    if not is_delta_table(fact_path):
        fact_df.write.format("delta").mode("overwrite").save(str(fact_path))
        return fact_df.count(), 0

    fact_table = DeltaTable.forPath(spark, str(fact_path))
    update_cols = {
        "observation_time": "source.observation_time",
        "concentration_ugm3": "source.concentration_ugm3",
        "source": "source.source",
        "ingestion_time": "source.ingestion_time",
        "gold_processed_time": "source.gold_processed_time",
    }
    (
        fact_table.alias("target")
        .merge(fact_df.alias("source"), "target.fact_key = source.fact_key")
        .whenMatchedUpdate(
            condition="source.ingestion_time > target.ingestion_time",
            set=update_cols,
        )
        .whenNotMatchedInsertAll()
        .execute()
    )

    metrics = (
        fact_table.history(1)
        .select("operationMetrics")
        .collect()[0]["operationMetrics"]
    )
    return int(metrics.get("numTargetRowsInserted", 0)), int(
        metrics.get("numTargetRowsUpdated", 0)
    )


def check_referential_integrity(
    fact_df: DataFrame,
    dim_date_df: DataFrame,
    dim_time_df: DataFrame,
    dim_city_df: DataFrame,
    dim_pollutant_df: DataFrame,
    expected_fact_rows: int,
) -> dict[str, int]:
    """Validate foreign keys, nulls, grain uniqueness, and Silver->Gold row counts."""
    checks: dict[str, int] = {
        "null_fk_rows": fact_df.filter(
            F.col("date_key").isNull()
            | F.col("time_key").isNull()
            | F.col("city_key").isNull()
            | F.col("pollutant_key").isNull()
        ).count(),
        "orphan_date_keys": fact_df.join(dim_date_df, on="date_key", how="left_anti").count(),
        "orphan_time_keys": fact_df.join(dim_time_df, on="time_key", how="left_anti").count(),
        "orphan_city_keys": fact_df.join(dim_city_df, on="city_key", how="left_anti").count(),
        "orphan_pollutant_keys": fact_df.join(
            dim_pollutant_df, on="pollutant_key", how="left_anti"
        ).count(),
    }

    fact_count = fact_df.count()
    distinct_keys = fact_df.select("fact_key").distinct().count()
    checks["duplicate_fact_keys"] = fact_count - distinct_keys
    checks["row_count_mismatch"] = abs(fact_count - expected_fact_rows)

    failed = {k: v for k, v in checks.items() if v != 0}
    if failed:
        raise ValueError(f"Gold referential integrity check failed: {failed}")
    return checks


def build_gold(
    config_path: Path = DEFAULT_CONFIG_PATH,
    silver_path: Path | None = None,
    gold_base_path: Path | None = None,
    change_time: datetime | None = None,
    spark: SparkSession | None = None,
) -> dict[str, Any]:
    """Build all Gold star-schema tables and verify referential integrity."""
    config = load_config(config_path)
    silver_dir = silver_path or (PROJECT_ROOT / config["silver_table_path"])
    gold_dir = gold_base_path or (PROJECT_ROOT / config["gold_base_path"])
    gold_dir.mkdir(parents=True, exist_ok=True)

    dim_date_dir = gold_dir / "dim_date"
    dim_time_dir = gold_dir / "dim_time"
    dim_city_dir = gold_dir / "dim_city"
    dim_pollutant_dir = gold_dir / "dim_pollutant"
    fact_dir = gold_dir / "fact_air_quality"

    owns_spark = spark is None
    if spark is None:
        spark = get_spark_session("AirSense-Gold-Star-Schema")

    try:
        silver_df = spark.read.format("delta").load(str(silver_dir)).cache()
        silver_rows = silver_df.count()
        silver_min_time = silver_df.agg(F.min("observation_time")).collect()[0][0]
        if silver_min_time is None:
            raise ValueError("Silver table is empty; cannot build Gold tables.")

        dim_date_df = build_dim_date(silver_df, dim_date_dir)
        dim_time_df = build_dim_time(spark, dim_time_dir)
        dim_pollutant_df = build_dim_pollutant(
            spark, config["pollutants"], dim_pollutant_dir
        )
        dim_city_df, scd2_stats = upsert_dim_city_scd2(
            spark=spark,
            config=config,
            silver_min_time=silver_min_time,
            dim_city_path=dim_city_dir,
            change_time=change_time,
        )

        fact_inserted, fact_updated = build_fact_air_quality(
            spark=spark,
            silver_df=silver_df,
            dim_city_df=dim_city_df,
            pollutants=config["pollutants"],
            fact_path=fact_dir,
        )

        fact_df = spark.read.format("delta").load(str(fact_dir))
        expected_fact_rows = silver_rows * len(config["pollutants"])
        integrity = check_referential_integrity(
            fact_df=fact_df,
            dim_date_df=dim_date_df,
            dim_time_df=dim_time_df,
            dim_city_df=dim_city_df,
            dim_pollutant_df=dim_pollutant_df,
            expected_fact_rows=expected_fact_rows,
        )

        summary = {
            "silver_rows": silver_rows,
            "dim_date_rows": dim_date_df.count(),
            "dim_time_rows": dim_time_df.count(),
            "dim_city_rows": dim_city_df.count(),
            "dim_city_scd2_inserted": scd2_stats["inserted"],
            "dim_city_scd2_expired": scd2_stats["expired"],
            "dim_pollutant_rows": dim_pollutant_df.count(),
            "fact_rows": fact_df.count(),
            "fact_inserted": fact_inserted,
            "fact_updated": fact_updated,
            "integrity": integrity,
        }

        print("\n=== Gold Star Schema Summary ===")
        print(f"Silver rows read            : {summary['silver_rows']}")
        print(f"dim_date rows               : {summary['dim_date_rows']}")
        print(f"dim_time rows               : {summary['dim_time_rows']}")
        print(f"dim_pollutant rows          : {summary['dim_pollutant_rows']}")
        print(
            f"dim_city rows (SCD2)        : {summary['dim_city_rows']} "
            f"({scd2_stats['inserted']} inserted, {scd2_stats['expired']} expired)"
        )
        print(
            f"fact_air_quality rows       : {summary['fact_rows']} "
            f"({fact_inserted} inserted, {fact_updated} updated)"
        )
        print(f"Referential integrity       : PASSED {integrity}\n")

        silver_df.unpersist()
        return summary

    finally:
        if owns_spark:
            spark.stop()


if __name__ == "__main__":
    build_gold()
