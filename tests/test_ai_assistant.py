"""Unit tests for AI assistant SQL guardrails, RAG retrieval, and API key handling."""

import os
import sys
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from ai_assistant import (
    MAX_ROWS,
    call_gemini,
    execute_gold_sql,
    load_gold_into_duckdb,
    retrieve_guideline_chunks,
    validate_sql_query,
)


def test_validate_sql_allows_select_and_cte_on_gold_tables():
    sql = """
    WITH city_avg AS (
        SELECT c.city_name, AVG(f.concentration_ugm3) AS avg_val
        FROM fact_air_quality f
        JOIN dim_city c ON f.city_key = c.city_key
        JOIN dim_pollutant p ON f.pollutant_key = p.pollutant_key
        WHERE p.pollutant_code = 'pm2_5'
        GROUP BY c.city_name
    )
    SELECT * FROM city_avg ORDER BY avg_val DESC LIMIT 500
    """
    safe = validate_sql_query(sql)
    assert safe.startswith("SELECT * FROM (")
    assert safe.endswith(f"LIMIT {MAX_ROWS}")


@pytest.mark.parametrize(
    "bad_sql",
    [
        "DROP TABLE fact_air_quality",
        "DELETE FROM dim_city WHERE city_name = 'Delhi'",
        "INSERT INTO dim_city VALUES (99, 'X')",
        "SELECT * FROM bronze_air_quality",
        "SELECT * FROM silver_air_quality",
        "SELECT * FROM silver_quarantine",
        "SELECT * FROM information_schema.tables",
        "SELECT * FROM dim_city; DROP TABLE dim_city",
        "SELECT * FROM read_parquet('data/bronze/air_quality/*.parquet')",
        "/* DROP */ UPDATE dim_city SET region = 'X'",
        "SELECT * FROM dim_city -- ; SELECT * FROM silver_air_quality\n; DELETE FROM dim_city",
    ],
)
def test_validate_sql_blocks_unsafe_or_non_gold_queries(bad_sql):
    with pytest.raises(ValueError):
        validate_sql_query(bad_sql)


def test_validate_sql_allows_keywords_inside_string_literals():
    sql = "SELECT city_name FROM dim_city WHERE city_name != 'drop delete insert'"
    safe = validate_sql_query(sql)
    assert "LIMIT 50" in safe


def test_execute_gold_sql_caps_rows_at_max_rows():
    con = load_gold_into_duckdb()
    try:
        _, df = execute_gold_sql("SELECT * FROM fact_air_quality LIMIT 500", con=con)
        assert len(df) == MAX_ROWS
    finally:
        con.close()


def test_rag_retrieves_matching_guideline_and_ignores_readme(tmp_path):
    (tmp_path / "README.md").write_text("PM2.5 guideline readme decoy text.", encoding="utf-8")
    (tmp_path / "who_2021_sample.md").write_text(
        "The WHO recommended 24-hour mean limit for PM2.5 is 15 micrograms per cubic meter.",
        encoding="utf-8",
    )
    results = retrieve_guideline_chunks("What is the WHO 24-hour limit for PM2.5?", tmp_path)
    assert len(results) == 1
    assert results[0]["source_file"] == "who_2021_sample.md"
    assert "15 micrograms" in results[0]["text"]


def test_call_gemini_uses_env_var_and_header_not_url():
    mock_resp = MagicMock()
    mock_resp.raise_for_status.return_value = None
    mock_resp.json.return_value = {
        "candidates": [{"content": {"parts": [{"text": "ok"}]}}]
    }

    with patch.dict(os.environ, {"GEMINI_API_KEY": "test-dummy-key"}, clear=False):
        with patch("ai_assistant.requests.post", return_value=mock_resp) as mock_post:
            out = call_gemini("hello")

    assert out == "ok"
    called_url = mock_post.call_args.args[0]
    called_headers = mock_post.call_args.kwargs["headers"]
    assert "test-dummy-key" not in called_url
    assert called_headers["x-goog-api-key"] == "test-dummy-key"


def test_call_gemini_raises_when_api_key_missing():
    env_copy = {k: v for k, v in os.environ.items() if k != "GEMINI_API_KEY"}
    with patch.dict(os.environ, env_copy, clear=True):
        with pytest.raises(EnvironmentError, match="GEMINI_API_KEY"):
            call_gemini("hello")
