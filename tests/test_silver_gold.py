"""PySpark integration tests proving Silver quarantine, idempotent MERGE, and Gold SCD2."""

import json
import sys
from datetime import datetime, timezone
from pathlib import Path

import pytest
from pyspark.sql.types import DoubleType, StringType, StructField, StructType, TimestampType

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from build_gold import build_gold
from clean_silver import clean_silver
from spark_session import get_spark_session

FIXTURE_PATH = Path(__file__).resolve().parent / "fixtures" / "bad_bronze_sample.json"
CONFIG_PATH = Path(__file__).resolve().parent.parent / "config" / "cities.json"

TEST_BRONZE_SCHEMA = StructType([
    StructField("city", StringType(), True),
    StructField("latitude", DoubleType(), True),
    StructField("longitude", DoubleType(), True),
    StructField("timezone", StringType(), True),
    StructField("time", StringType(), True),
    StructField("pm2_5", DoubleType(), True),
    StructField("pm10", DoubleType(), True),
    StructField("nitrogen_dioxide", DoubleType(), True),
    StructField("ozone", DoubleType(), True),
    StructField("source", StringType(), True),
    StructField("ingestion_time", TimestampType(), True),
])


@pytest.fixture(scope="module")
def spark():
    session = get_spark_session("AirSense-Pytest")
    yield session
    session.stop()


def _write_bad_bronze_fixture(spark, target_dir: Path) -> None:
    raw = json.loads(FIXTURE_PATH.read_text(encoding="utf-8"))
    rows = [
        (
            item["city"],
            item["latitude"],
            item["longitude"],
            item["timezone"],
            item["time"],
            item["pm2_5"],
            item["pm10"],
            item["nitrogen_dioxide"],
            item["ozone"],
            item["source"],
            datetime.fromisoformat(item["ingestion_time"]),
        )
        for item in raw
    ]
    spark.createDataFrame(rows, schema=TEST_BRONZE_SCHEMA).write.format("delta").save(
        str(target_dir)
    )


def test_silver_quarantine_bad_data_and_idempotency(spark, tmp_path):
    bronze_dir = tmp_path / "bronze"
    silver_dir = tmp_path / "silver"
    quarantine_dir = tmp_path / "quarantine"
    _write_bad_bronze_fixture(spark, bronze_dir)

    run1 = clean_silver(
        bronze_path=bronze_dir,
        silver_path=silver_dir,
        quarantine_path=quarantine_dir,
        spark=spark,
    )
    assert run1["rows_read"] == 8
    assert run1["duplicates_dropped"] == 1
    assert run1["rows_valid"] == 2
    assert run1["rows_rejected"] == 5
    assert run1["missing_hours"] == 1

    # Confirm the newer snapshot (82.5) won window deduplication for 10:00 IST.
    silver_10am = (
        spark.read.format("delta")
        .load(str(silver_dir))
        .filter("city = 'Kolkata' AND observation_hour = 10")
        .collect()[0]
    )
    assert silver_10am["pm2_5_ugm3"] == 82.5

    # Confirm every bad row landed in quarantine with the expected reason.
    reasons = {
        r["quarantine_reason"]
        for r in spark.read.format("delta").load(str(quarantine_dir)).select("quarantine_reason").collect()
    }
    assert reasons == {
        "null_pm2_5_ugm3",
        "negative_pm10_ugm3",
        "negative_no2_ugm3;null_o3_ugm3",
        "null_or_invalid_time",
        "null_city",
    }

    # Rerunning Silver on the same Bronze snapshot must create zero duplicates.
    run2 = clean_silver(
        bronze_path=bronze_dir,
        silver_path=silver_dir,
        quarantine_path=quarantine_dir,
        spark=spark,
    )
    assert run2["silver_inserted"] == 0
    assert run2["silver_updated"] == 0
    assert run2["quarantine_inserted"] == 0
    assert spark.read.format("delta").load(str(quarantine_dir)).count() == 5


def test_gold_star_schema_and_scd2_priority_change(spark, tmp_path):
    bronze_dir = tmp_path / "bronze"
    silver_dir = tmp_path / "silver"
    quarantine_dir = tmp_path / "quarantine"
    gold_dir = tmp_path / "gold"
    _write_bad_bronze_fixture(spark, bronze_dir)

    clean_silver(
        bronze_path=bronze_dir,
        silver_path=silver_dir,
        quarantine_path=quarantine_dir,
        spark=spark,
    )

    cfg = json.loads(CONFIG_PATH.read_text(encoding="utf-8"))
    cfg_path = tmp_path / "cities.json"
    cfg_path.write_text(json.dumps(cfg), encoding="utf-8")

    # Initial Gold build: 2 clean Silver rows x 4 pollutants = 8 fact rows.
    g1 = build_gold(
        config_path=cfg_path,
        silver_path=silver_dir,
        gold_base_path=gold_dir,
        spark=spark,
    )
    assert g1["fact_rows"] == 8
    assert g1["dim_city_rows"] == 5

    # Change Kolkata monitoring_priority High -> Critical to trigger SCD Type 2.
    for city in cfg["cities"]:
        if city["name"] == "Kolkata":
            city["monitoring_priority"] = "Critical"
    cfg_path.write_text(json.dumps(cfg), encoding="utf-8")

    g2 = build_gold(
        config_path=cfg_path,
        silver_path=silver_dir,
        gold_base_path=gold_dir,
        change_time=datetime(2026, 12, 23, 0, 0, tzinfo=timezone.utc),
        spark=spark,
    )
    assert g2["dim_city_rows"] == 6
    assert g2["dim_city_scd2_inserted"] == 1
    assert g2["dim_city_scd2_expired"] == 1
    assert g2["fact_inserted"] == 0
    assert g2["fact_updated"] == 0

    kolkata_versions = (
        spark.read.format("delta")
        .load(str(gold_dir / "dim_city"))
        .filter("city_name = 'Kolkata'")
        .orderBy("city_key")
        .collect()
    )
    assert len(kolkata_versions) == 2
    assert kolkata_versions[0]["monitoring_priority"] == "High"
    assert kolkata_versions[0]["is_current"] is False
    assert kolkata_versions[1]["monitoring_priority"] == "Critical"
    assert kolkata_versions[1]["is_current"] is True
