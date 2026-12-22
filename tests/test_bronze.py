"""Unit tests for Bronze ingestion helpers (no network or Spark required)."""

import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import MagicMock, patch
from zoneinfo import ZoneInfo

import pytest
import requests

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from ingest_bronze import compute_city_window, fetch_city_payload, parse_city_rows

IST = ZoneInfo("Asia/Kolkata")
SAMPLE_CITY = {"name": "Kolkata", "latitude": 22.5726, "longitude": 88.3639}


def test_compute_city_window_initial_backfill():
    now_ist = datetime(2026, 12, 22, 23, 0, tzinfo=IST)
    start, end = compute_city_window(
        latest_time=None,
        now_hour_local=now_ist,
        initial_load_days=90,
        overlap_hours=6,
    )
    assert start == now_ist - timedelta(days=90)
    assert end == now_ist


def test_compute_city_window_incremental_overlap():
    latest = datetime(2026, 12, 22, 18, 0, tzinfo=IST)
    now_ist = datetime(2026, 12, 22, 23, 0, tzinfo=IST)
    start, end = compute_city_window(
        latest_time=latest,
        now_hour_local=now_ist,
        initial_load_days=90,
        overlap_hours=6,
    )
    assert start == datetime(2026, 12, 22, 12, 0, tzinfo=IST)
    assert end == now_ist


def test_parse_city_rows_excludes_future_hours_and_preserves_nulls():
    payload = {
        "latitude": 22.5,
        "longitude": 88.375,
        "timezone": "Asia/Kolkata",
        "hourly": {
            "time": [
                "2026-12-22T16:00",  # before window -> trimmed
                "2026-12-22T17:00",  # kept (with null pm2_5 preserved raw)
                "2026-12-22T23:00",  # kept (cutoff hour)
                "2026-12-23T00:00",  # future -> excluded
                "2026-12-23T01:00",  # future -> excluded
            ],
            "pm2_5": [10.0, None, 30.0, 40.0, 50.0],
            "pm10": [20.0, 25.0, 35.0, 45.0, 55.0],
            "nitrogen_dioxide": [5.0, 6.0, 7.0, 8.0, 9.0],
            "ozone": [60.0, 61.0, 62.0, 63.0, 64.0],
        },
    }
    rows, excluded = parse_city_rows(
        payload=payload,
        city_name="Kolkata",
        source="open-meteo-air-quality",
        tz=IST,
        window_start=datetime(2026, 12, 22, 17, 0, tzinfo=IST),
        window_end=datetime(2026, 12, 22, 23, 0, tzinfo=IST),
        ingestion_time=datetime(2026, 12, 22, 18, 0, tzinfo=timezone.utc),
    )
    assert [r[4] for r in rows] == ["2026-12-22T17:00", "2026-12-22T23:00"]
    assert rows[0][5] is None  # Bronze keeps raw nulls
    assert excluded == 2


def test_fetch_city_payload_retries_on_500_then_succeeds():
    fail_resp = MagicMock(status_code=500)
    ok_resp = MagicMock(status_code=200)
    ok_resp.raise_for_status.return_value = None
    ok_resp.json.return_value = {"hourly": {"time": ["2026-12-22T10:00"]}}

    session = MagicMock()
    session.get.side_effect = [fail_resp, ok_resp]

    with patch("ingest_bronze.time.sleep") as mock_sleep:
        payload = fetch_city_payload(
            session=session,
            api_url="https://example.com/aq",
            city=SAMPLE_CITY,
            hourly_variables=["pm2_5"],
            tz_name="Asia/Kolkata",
            start_date="2026-12-22",
            end_date="2026-12-22",
            timeout_seconds=10,
            max_retries=3,
            backoff_seconds=1,
        )

    assert payload["hourly"]["time"] == ["2026-12-22T10:00"]
    assert session.get.call_count == 2
    mock_sleep.assert_called_once_with(1)


def test_fetch_city_payload_fails_fast_on_400():
    bad_resp = MagicMock(status_code=400)
    bad_resp.raise_for_status.side_effect = requests.HTTPError(
        "400 Bad Request", response=bad_resp
    )
    session = MagicMock()
    session.get.return_value = bad_resp

    with patch("ingest_bronze.time.sleep") as mock_sleep:
        with pytest.raises(requests.HTTPError):
            fetch_city_payload(
                session=session,
                api_url="https://example.com/aq",
                city=SAMPLE_CITY,
                hourly_variables=["pm2_5"],
                tz_name="Asia/Kolkata",
                start_date="2026-12-22",
                end_date="2026-12-22",
                timeout_seconds=10,
                max_retries=3,
                backoff_seconds=1,
            )

    assert session.get.call_count == 1
    mock_sleep.assert_not_called()
