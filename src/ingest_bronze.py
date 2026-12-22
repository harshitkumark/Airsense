"""Step 1 (Bronze): Ingest raw hourly air quality data from Open-Meteo into Delta Lake.

Usage:
    python src/ingest_bronze.py
"""

import json
import logging
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import requests
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType, TimestampType

from spark_session import get_spark_session

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_CONFIG_PATH = PROJECT_ROOT / "config" / "cities.json"

# HTTP status codes worth retrying because they are usually temporary.
RETRYABLE_STATUS_CODES = {429, 500, 502, 503, 504}

# Explicit schema prevents type inference failures if a batch has all nulls.
BRONZE_SCHEMA = StructType([
    StructField("city", StringType(), nullable=False),
    StructField("latitude", DoubleType(), nullable=True),
    StructField("longitude", DoubleType(), nullable=True),
    StructField("timezone", StringType(), nullable=True),
    StructField("time", StringType(), nullable=False),
    StructField("pm2_5", DoubleType(), nullable=True),
    StructField("pm10", DoubleType(), nullable=True),
    StructField("nitrogen_dioxide", DoubleType(), nullable=True),
    StructField("ozone", DoubleType(), nullable=True),
    StructField("source", StringType(), nullable=False),
    StructField("ingestion_time", TimestampType(), nullable=False),
])

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)
logger = logging.getLogger(__name__)


def load_config(config_path: Path = DEFAULT_CONFIG_PATH) -> dict[str, Any]:
    """Read city coordinates and ingestion settings from JSON config."""
    with config_path.open("r", encoding="utf-8") as f:
        return json.load(f)


def is_delta_table(table_path: Path) -> bool:
    """Return True if a Delta table already exists at table_path."""
    return (table_path / "_delta_log").is_dir()


def get_latest_times_by_city(
    spark: SparkSession,
    table_path: Path,
    tz: ZoneInfo,
) -> dict[str, datetime]:
    """Find the most recent raw hourly timestamp saved for each city."""
    if not is_delta_table(table_path):
        return {}

    rows = (
        spark.read.format("delta")
        .load(str(table_path))
        .groupBy("city")
        .agg(F.max("time").alias("max_time"))
        .collect()
    )

    latest: dict[str, datetime] = {}
    for row in rows:
        if row["max_time"]:
            # Open-Meteo returns local ISO strings (e.g. "2026-12-22T23:00").
            latest[row["city"]] = datetime.fromisoformat(row["max_time"]).replace(tzinfo=tz)
    return latest


def compute_city_window(
    latest_time: datetime | None,
    now_hour_local: datetime,
    initial_load_days: int,
    overlap_hours: int,
) -> tuple[datetime, datetime]:
    """Return inclusive (start_hour, end_hour) for a city's fetch window."""
    if latest_time is None:
        # First run: pull the past N days up to the current hour.
        start_hour = now_hour_local - timedelta(days=initial_load_days)
    else:
        # Later runs: step back slightly so late API updates are re-fetched.
        start_hour = latest_time - timedelta(hours=overlap_hours)

    # Guard against clock skew or future timestamps if any ever existed.
    if start_hour > now_hour_local:
        start_hour = now_hour_local - timedelta(hours=overlap_hours)

    return start_hour, now_hour_local


def fetch_city_payload(
    session: requests.Session,
    api_url: str,
    city: dict[str, Any],
    hourly_variables: list[str],
    tz_name: str,
    start_date: str,
    end_date: str,
    timeout_seconds: int,
    max_retries: int,
    backoff_seconds: float,
) -> dict[str, Any]:
    """Call Open-Meteo with timeout, retries, and exponential backoff."""
    params = {
        "latitude": city["latitude"],
        "longitude": city["longitude"],
        "hourly": ",".join(hourly_variables),
        "timezone": tz_name,
        "start_date": start_date,
        "end_date": end_date,
    }

    last_error: Exception | None = None
    for attempt in range(1, max_retries + 1):
        try:
            response = session.get(api_url, params=params, timeout=timeout_seconds)

            if response.status_code in RETRYABLE_STATUS_CODES:
                raise requests.HTTPError(
                    f"HTTP {response.status_code} (retryable) for {city['name']}",
                    response=response,
                )

            # Fail fast on non-retryable 4xx errors such as bad query params.
            response.raise_for_status()
            payload = response.json()

            if "hourly" not in payload or "time" not in payload["hourly"]:
                raise ValueError(f"Missing 'hourly.time' in API response for {city['name']}")

            return payload

        except (requests.Timeout, requests.ConnectionError, requests.HTTPError) as exc:
            # Do not retry client errors other than 429 (rate limit).
            if (
                isinstance(exc, requests.HTTPError)
                and exc.response is not None
                and exc.response.status_code not in RETRYABLE_STATUS_CODES
            ):
                logger.error("Non-retryable HTTP error for %s: %s", city["name"], exc)
                raise

            last_error = exc
            if attempt < max_retries:
                wait_seconds = backoff_seconds * (2 ** (attempt - 1))
                logger.warning(
                    "Attempt %d/%d failed for %s (%s). Retrying in %.1fs...",
                    attempt,
                    max_retries,
                    city["name"],
                    exc,
                    wait_seconds,
                )
                time.sleep(wait_seconds)
            else:
                logger.error(
                    "All %d attempts failed for %s: %s",
                    max_retries,
                    city["name"],
                    exc,
                )

        except (ValueError, json.JSONDecodeError) as exc:
            logger.error("Invalid API payload for %s: %s", city["name"], exc)
            raise

    raise RuntimeError(f"Failed to fetch data for {city['name']}") from last_error


def to_float_or_none(value: Any) -> float | None:
    """Keep nulls as None and cast numeric values to float without cleaning."""
    if value is None:
        return None
    return float(value)


def parse_city_rows(
    payload: dict[str, Any],
    city_name: str,
    source: str,
    tz: ZoneInfo,
    window_start: datetime,
    window_end: datetime,
    ingestion_time: datetime,
) -> tuple[list[tuple[Any, ...]], int]:
    """Convert raw hourly arrays into Bronze tuples and drop future hours."""
    hourly = payload["hourly"]
    times = hourly["time"]

    pm2_5_list = hourly.get("pm2_5")
    pm10_list = hourly.get("pm10")
    no2_list = hourly.get("nitrogen_dioxide")
    ozone_list = hourly.get("ozone")

    for var_name, values in [
        ("pm2_5", pm2_5_list),
        ("pm10", pm10_list),
        ("nitrogen_dioxide", no2_list),
        ("ozone", ozone_list),
    ]:
        if values is None or len(values) != len(times):
            raise ValueError(
                f"Variable '{var_name}' length mismatch for {city_name}"
            )

    rows: list[tuple[Any, ...]] = []
    excluded_future = 0
    response_lat = to_float_or_none(payload.get("latitude"))
    response_lon = to_float_or_none(payload.get("longitude"))
    response_tz = payload.get("timezone")

    for idx, time_str in enumerate(times):
        row_dt = datetime.fromisoformat(time_str).replace(tzinfo=tz)

        # Exclude future forecast hours strictly after the current local hour.
        if row_dt > window_end:
            excluded_future += 1
            continue

        # Trim rows earlier than the requested window (API returns full calendar days).
        if row_dt < window_start:
            continue

        rows.append((
            city_name,
            response_lat,
            response_lon,
            response_tz,
            time_str,
            to_float_or_none(pm2_5_list[idx]),
            to_float_or_none(pm10_list[idx]),
            to_float_or_none(no2_list[idx]),
            to_float_or_none(ozone_list[idx]),
            source,
            ingestion_time,
        ))

    return rows, excluded_future


def ingest_bronze(
    config_path: Path = DEFAULT_CONFIG_PATH,
    spark: SparkSession | None = None,
) -> int:
    """Fetch Open-Meteo data for all configured cities and append to Bronze Delta."""
    config = load_config(config_path)
    tz_name = config["timezone"]
    tz = ZoneInfo(tz_name)
    bronze_path = PROJECT_ROOT / config["bronze_table_path"]
    bronze_path.parent.mkdir(parents=True, exist_ok=True)

    # Current hour in Asia/Kolkata — anything later is a future forecast hour.
    now_local = datetime.now(tz)
    now_hour_local = now_local.replace(minute=0, second=0, microsecond=0)
    ingestion_time = datetime.now(timezone.utc)

    owns_spark = spark is None
    if spark is None:
        spark = get_spark_session("AirSense-Bronze-Ingestion")
    try:
        latest_by_city = get_latest_times_by_city(spark, bronze_path, tz)
        run_mode = "incremental" if latest_by_city else "initial_backfill"
        logger.info(
            "Starting Bronze ingestion (%s) | cutoff=%s %s",
            run_mode,
            now_hour_local.isoformat(),
            tz_name,
        )

        req_cfg = config["request"]
        all_rows: list[tuple[Any, ...]] = []

        with requests.Session() as session:
            for city in config["cities"]:
                city_name = city["name"]
                window_start, window_end = compute_city_window(
                    latest_time=latest_by_city.get(city_name),
                    now_hour_local=now_hour_local,
                    initial_load_days=config["initial_load_days"],
                    overlap_hours=config["overlap_hours"],
                )

                start_date = window_start.date().isoformat()
                end_date = window_end.date().isoformat()
                logger.info(
                    "Fetching %s | window=%s to %s (dates %s..%s)",
                    city_name,
                    window_start.strftime("%Y-%m-%dT%H:%M"),
                    window_end.strftime("%Y-%m-%dT%H:%M"),
                    start_date,
                    end_date,
                )

                payload = fetch_city_payload(
                    session=session,
                    api_url=config["api_url"],
                    city=city,
                    hourly_variables=config["hourly_variables"],
                    tz_name=tz_name,
                    start_date=start_date,
                    end_date=end_date,
                    timeout_seconds=req_cfg["timeout_seconds"],
                    max_retries=req_cfg["max_retries"],
                    backoff_seconds=req_cfg["backoff_seconds"],
                )

                city_rows, excluded_future = parse_city_rows(
                    payload=payload,
                    city_name=city_name,
                    source=config["source"],
                    tz=tz,
                    window_start=window_start,
                    window_end=window_end,
                    ingestion_time=ingestion_time,
                )
                logger.info(
                    "Fetched %s | kept=%d rows | excluded_future=%d hours",
                    city_name,
                    len(city_rows),
                    excluded_future,
                )
                all_rows.extend(city_rows)

        if not all_rows:
            logger.warning("No rows collected; skipping Bronze write.")
            return 0

        df = spark.createDataFrame(all_rows, schema=BRONZE_SCHEMA)

        # Append-only Bronze table preserves raw history, including overlaps.
        df.write.format("delta").mode("append").save(str(bronze_path))
        logger.info("Appended %d raw rows to %s", len(all_rows), bronze_path)
        return len(all_rows)

    finally:
        if owns_spark:
            spark.stop()


if __name__ == "__main__":
    ingest_bronze()
