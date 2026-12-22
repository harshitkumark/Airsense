"""Step 4: Execute Spark SQL analytics and reconciliation queries against Delta tables.

Usage:
    python src/run_sql_analytics.py
"""

import json
import re
from pathlib import Path
from typing import Any

from pyspark.sql import SparkSession

from spark_session import get_spark_session

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_CONFIG_PATH = PROJECT_ROOT / "config" / "cities.json"
ANALYTICS_SQL_PATH = PROJECT_ROOT / "sql" / "analytics.sql"
RECONCILIATION_SQL_PATH = PROJECT_ROOT / "sql" / "reconciliation.sql"


def load_config(config_path: Path = DEFAULT_CONFIG_PATH) -> dict[str, Any]:
    """Load table paths from config/cities.json."""
    with config_path.open("r", encoding="utf-8") as f:
        return json.load(f)


def parse_named_queries(sql_path: Path) -> list[tuple[str, str]]:
    """Split a SQL file into (name, query) pairs using '-- @name:' markers."""
    text = sql_path.read_text(encoding="utf-8")
    pattern = re.compile(r"^--\s*@name:\s*(\S+)\s*$", re.MULTILINE)
    matches = list(pattern.finditer(text))
    if not matches:
        raise ValueError(f"No '-- @name:' query markers found in {sql_path}")

    queries: list[tuple[str, str]] = []
    for idx, match in enumerate(matches):
        name = match.group(1)
        start = match.end()
        end = matches[idx + 1].start() if idx + 1 < len(matches) else len(text)
        body = text[start:end].strip().rstrip(";").strip()
        if body:
            queries.append((name, body))
    return queries


def register_temp_views(spark: SparkSession, config: dict[str, Any]) -> None:
    """Register Bronze, Silver, Quarantine, and Gold Delta tables as SQL views."""
    gold_base = PROJECT_ROOT / config["gold_base_path"]
    views = {
        "bronze_air_quality": PROJECT_ROOT / config["bronze_table_path"],
        "silver_air_quality": PROJECT_ROOT / config["silver_table_path"],
        "silver_quarantine": PROJECT_ROOT / config["quarantine_table_path"],
        "fact_air_quality": gold_base / "fact_air_quality",
        "dim_date": gold_base / "dim_date",
        "dim_time": gold_base / "dim_time",
        "dim_city": gold_base / "dim_city",
        "dim_pollutant": gold_base / "dim_pollutant",
    }
    for view_name, path in views.items():
        spark.read.format("delta").load(str(path)).createOrReplaceTempView(view_name)


def run_all_queries(config_path: Path = DEFAULT_CONFIG_PATH) -> None:
    """Run all analytics and reconciliation queries and assert PASS status."""
    config = load_config(config_path)
    spark = get_spark_session("AirSense-SQL-Analytics")
    try:
        register_temp_views(spark, config)

        print("\n================ ANALYTICS QUERIES ================\n")
        for name, query in parse_named_queries(ANALYTICS_SQL_PATH):
            print(f"--- Query: {name} ---")
            # Show full results for compact tables, top 15 rows for long time series.
            limit = 15 if name in ("daily_average_per_city", "rolling_7d_pm25", "week_over_week_change") else 25
            spark.sql(query).show(limit, truncate=False)

        print("\n================ RECONCILIATION QUERIES ================\n")
        for name, query in parse_named_queries(RECONCILIATION_SQL_PATH):
            print(f"--- Reconciliation: {name} ---")
            df = spark.sql(query)
            df.show(20, truncate=False)
            statuses = {row["status"] for row in df.select("status").collect()}
            if statuses != {"PASS"}:
                raise AssertionError(f"Reconciliation '{name}' failed with statuses: {statuses}")

        print("ALL RECONCILIATION CHECKS PASSED.")
    finally:
        spark.stop()


if __name__ == "__main__":
    run_all_queries()
