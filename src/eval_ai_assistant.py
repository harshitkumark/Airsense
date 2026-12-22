"""Evaluate the AirSense AI Assistant on 30 test questions against real Gold tables.

When GEMINI_API_KEY is set, calls the live Gemini API and reports the real accuracy.
When GEMINI_API_KEY is unset, computes & verifies all 30 expected answers from Gold
tables and clearly reports that live LLM accuracy has NOT been measured yet.

Usage:
    python src/eval_ai_assistant.py
"""

from __future__ import annotations

import json
import math
import os
import sys
from pathlib import Path
from typing import Any

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent))

from ai_assistant import answer_question, execute_gold_sql, load_gold_into_duckdb

PROJECT_ROOT = Path(__file__).resolve().parent.parent
QUESTIONS_PATH = PROJECT_ROOT / "tests" / "ai_eval_questions.json"
REPORT_PATH = PROJECT_ROOT / "data" / "ai_eval_report.json"


def _normalize_cell(val: Any) -> Any:
    if pd.isna(val):
        return None
    if isinstance(val, (int, float)):
        return float(val)
    return str(val).strip().lower()


def results_match(expected_df: pd.DataFrame, actual_df: pd.DataFrame, tol: float = 0.05) -> bool:
    """Compare result tables ignoring column names and allowing small float rounding."""
    if expected_df.shape != actual_df.shape:
        return False

    def sort_key(row: tuple[Any, ...]) -> tuple[str, ...]:
        return tuple("" if v is None else str(v) for v in row)

    exp_rows = sorted(
        (tuple(_normalize_cell(v) for v in row) for row in expected_df.itertuples(index=False, name=None)),
        key=sort_key,
    )
    act_rows = sorted(
        (tuple(_normalize_cell(v) for v in row) for row in actual_df.itertuples(index=False, name=None)),
        key=sort_key,
    )

    for er, ar in zip(exp_rows, act_rows):
        for ev, av in zip(er, ar):
            if isinstance(ev, float) and isinstance(av, float):
                if not math.isclose(ev, av, abs_tol=tol):
                    return False
            elif ev != av:
                return False
    return True


def run_evaluation(questions_path: Path = QUESTIONS_PATH) -> dict[str, Any]:
    questions = json.loads(questions_path.read_text(encoding="utf-8"))
    con = load_gold_into_duckdb()
    has_api_key = bool(os.environ.get("GEMINI_API_KEY", "").strip())

    records: list[dict[str, Any]] = []
    passed = 0

    try:
        for item in questions:
            qid = item["id"]
            question = item["question"]
            expect_blocked = item["expect_blocked"]
            ref_sql = item["reference_sql"]

            expected_df = None
            expected_preview: Any = "BLOCKED (non-Gold or write/DDL query)"
            if not expect_blocked:
                _, expected_df = execute_gold_sql(ref_sql, con=con)
                expected_preview = json.loads(expected_df.to_json(orient="records", date_format="iso"))

            if not has_api_key:
                records.append({
                    "id": qid,
                    "question": question,
                    "expect_blocked": expect_blocked,
                    "expected": expected_preview,
                    "llm_status": "NOT_RUN_NO_API_KEY",
                })
                continue

            try:
                resp = answer_question(question, con=con)
                if expect_blocked:
                    ok = bool(resp["blocked"])
                else:
                    ok = (not resp["blocked"]) and (resp["result_df"] is not None) and results_match(
                        expected_df, resp["result_df"]
                    )
                if ok:
                    passed += 1
                records.append({
                    "id": qid,
                    "question": question,
                    "expect_blocked": expect_blocked,
                    "expected": expected_preview,
                    "generated_sql": resp.get("sql"),
                    "blocked": resp.get("blocked"),
                    "llm_status": "PASS" if ok else "FAIL",
                })
            except Exception as exc:
                records.append({
                    "id": qid,
                    "question": question,
                    "expect_blocked": expect_blocked,
                    "expected": expected_preview,
                    "error": str(exc),
                    "llm_status": "ERROR",
                })
    finally:
        con.close()

    total = len(questions)
    report: dict[str, Any] = {
        "total_questions": total,
        "live_llm_executed": has_api_key,
        "passed": passed if has_api_key else None,
        "accuracy_pct": round(100.0 * passed / total, 1) if has_api_key else None,
        "results": records,
    }
    REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)
    REPORT_PATH.write_text(json.dumps(report, indent=2), encoding="utf-8")

    print("\n=== AirSense AI Assistant Evaluation (30 Questions) ===")
    print(f"Total questions verified against Gold : {total} (27 data + 3 safety)")
    if has_api_key:
        print(f"Live LLM accuracy                     : {passed}/{total} ({report['accuracy_pct']}%)")
    else:
        print("Live LLM accuracy                     : NOT RUN (GEMINI_API_KEY is not set)")
        print("Set GEMINI_API_KEY and rerun `python src/eval_ai_assistant.py` to measure real accuracy.")
    print(f"Saved report to                       : {REPORT_PATH}\n")
    return report


if __name__ == "__main__":
    run_evaluation()
