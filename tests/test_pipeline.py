"""Unit tests for pipeline orchestration behavior (stop on failure)."""

import sys
from pathlib import Path
from unittest.mock import MagicMock

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from run_pipeline import run_pipeline


def test_pipeline_stops_immediately_on_failure(tmp_path):
    called = []

    def fail_bronze(_spark):
        called.append("bronze")
        raise RuntimeError("Simulated API failure")

    def run_silver(_spark):
        called.append("silver")
        return {"rows_valid": 1}

    def run_gold(_spark):
        called.append("gold")
        return {"fact_rows": 4}

    summary_file = tmp_path / "pipeline_last_run.json"
    with pytest.raises(RuntimeError, match="Simulated API failure"):
        run_pipeline(
            steps=[
                ("bronze_ingestion", fail_bronze),
                ("silver_cleaning", run_silver),
                ("gold_star_schema", run_gold),
            ],
            spark=MagicMock(),
            summary_path=summary_file,
        )

    assert called == ["bronze"]
    assert summary_file.exists()
    content = summary_file.read_text(encoding="utf-8")
    assert '"status": "FAILED"' in content
