"""Step 5: Orchestrate AirSense layers in order with timing, row counts, and stop-on-failure.

Order of execution:
    1. Bronze ingestion (Open-Meteo API -> data/bronze/air_quality)
    2. Silver cleaning  (Bronze -> data/silver/air_quality + data/silver/quarantine)
    3. Gold star schema (Silver -> data/gold/*)
    4. Reconciliation   (SQL checks across Bronze, Silver, Quarantine, and Gold)

Usage:
    python src/run_pipeline.py
"""

import json
import logging
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

from build_gold import build_gold
from clean_silver import clean_silver
from ingest_bronze import ingest_bronze
from run_sql_analytics import RECONCILIATION_SQL_PATH, parse_named_queries, register_temp_views
from spark_session import get_spark_session

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_CONFIG_PATH = PROJECT_ROOT / "config" / "cities.json"
LAST_RUN_PATH = PROJECT_ROOT / "data" / "pipeline_last_run.json"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)
logger = logging.getLogger(__name__)


def load_config(config_path: Path = DEFAULT_CONFIG_PATH) -> dict[str, Any]:
    """Load pipeline configuration JSON."""
    with config_path.open("r", encoding="utf-8") as f:
        return json.load(f)


def run_reconciliation(spark: Any, config: dict[str, Any]) -> dict[str, Any]:
    """Run all SQL reconciliation queries and fail if any status != PASS."""
    register_temp_views(spark, config)
    checks_passed = 0
    for name, query in parse_named_queries(RECONCILIATION_SQL_PATH):
        df = spark.sql(query)
        statuses = {row["status"] for row in df.select("status").collect()}
        if statuses != {"PASS"}:
            df.show(20, truncate=False)
            raise AssertionError(f"Reconciliation '{name}' failed with statuses: {statuses}")
        checks_passed += 1
    return {"checks_passed": checks_passed}


def save_run_summary(report: dict[str, Any], output_path: Path = LAST_RUN_PATH) -> None:
    """Persist the latest run summary inside data/ (ignored by Git)."""
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(json.dumps(report, indent=2), encoding="utf-8")


def run_pipeline(
    config_path: Path = DEFAULT_CONFIG_PATH,
    steps: list[tuple[str, Callable[[Any], Any]]] | None = None,
    spark: Any = None,
    summary_path: Path | None = LAST_RUN_PATH,
) -> dict[str, Any]:
    """Run pipeline stages in order, logging duration & counts and stopping on failure."""
    config = load_config(config_path)
    started_at = datetime.now(timezone.utc)
    pipeline_start = time.perf_counter()

    owns_spark = spark is None
    if spark is None:
        spark = get_spark_session("AirSense-Daily-Pipeline")

    if steps is None:
        steps = [
            ("bronze_ingestion", lambda s: {"rows_appended": ingest_bronze(config_path, spark=s)}),
            ("silver_cleaning", lambda s: clean_silver(config_path=config_path, spark=s)),
            ("gold_star_schema", lambda s: build_gold(config_path=config_path, spark=s)),
            ("sql_reconciliation", lambda s: run_reconciliation(s, config)),
        ]

    step_results: list[dict[str, Any]] = []
    overall_status = "SUCCESS"

    try:
        for step_name, step_fn in steps:
            logger.info("START step: %s", step_name)
            t0 = time.perf_counter()
            try:
                metrics = step_fn(spark)
                duration = round(time.perf_counter() - t0, 2)
                logger.info(
                    "PASS  step: %s | duration=%.2fs | metrics=%s",
                    step_name,
                    duration,
                    metrics,
                )
                step_results.append({
                    "step": step_name,
                    "status": "PASS",
                    "duration_seconds": duration,
                    "metrics": metrics,
                })
            except Exception as exc:
                duration = round(time.perf_counter() - t0, 2)
                overall_status = "FAILED"
                logger.error(
                    "FAIL  step: %s | duration=%.2fs | error=%s — stopping pipeline.",
                    step_name,
                    duration,
                    exc,
                )
                step_results.append({
                    "step": step_name,
                    "status": "FAIL",
                    "duration_seconds": duration,
                    "error": str(exc),
                })
                raise

    finally:
        total_duration = round(time.perf_counter() - pipeline_start, 2)
        report = {
            "status": overall_status,
            "started_at_utc": started_at.isoformat(),
            "finished_at_utc": datetime.now(timezone.utc).isoformat(),
            "total_duration_seconds": total_duration,
            "steps": step_results,
        }
        if summary_path is not None:
            save_run_summary(report, summary_path)

        print("\n=== AirSense Pipeline Summary ===")
        print(f"Overall status : {overall_status}")
        print(f"Total duration : {total_duration:.2f}s")
        for result in step_results:
            extra = result.get("metrics") or result.get("error", "")
            print(
                f"  - {result['step']:<18} | {result['status']:<4} | "
                f"{result['duration_seconds']:>6.2f}s | {extra}"
            )
        print()

        if owns_spark:
            spark.stop()

    return report


def main() -> int:
    try:
        run_pipeline()
        return 0
    except Exception:
        return 1


if __name__ == "__main__":
    sys.exit(main())
