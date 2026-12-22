"""Step 7: Natural-language-to-SQL AI Assistant with Gold-only guardrails and simple RAG.

Reads the LLM API key strictly from the GEMINI_API_KEY environment variable.
Executes read-only SELECT queries against Gold Delta tables loaded into DuckDB.
"""

from __future__ import annotations

import json
import math
import os
import re
from collections import Counter
from pathlib import Path
from typing import Any

import duckdb
import pandas as pd
import requests
from deltalake import DeltaTable
from pypdf import PdfReader

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_CONFIG_PATH = PROJECT_ROOT / "config" / "cities.json"
DEFAULT_GUIDELINES_DIR = PROJECT_ROOT / "docs" / "guidelines"

DEFAULT_GEMINI_MODEL = "gemini-3.8-flash"
GEMINI_API_BASE = "https://generativelanguage.googleapis.com/v1beta/models"

ALLOWED_GOLD_TABLES = frozenset({
    "fact_air_quality",
    "dim_date",
    "dim_time",
    "dim_city",
    "dim_pollutant",
})
MAX_ROWS = 50

# Write, DDL, admin, or file-reading keywords that must never run.
FORBIDDEN_KEYWORDS = frozenset({
    "INSERT", "UPDATE", "DELETE", "DROP", "ALTER", "CREATE", "TRUNCATE",
    "REPLACE", "MERGE", "GRANT", "REVOKE", "COPY", "ATTACH", "DETACH",
    "EXPORT", "IMPORT", "PRAGMA", "CALL", "EXECUTE", "EXPLAIN", "DESCRIBE",
    "SHOW", "SET", "LOAD", "INSTALL", "READ_CSV", "READ_CSV_AUTO",
    "READ_PARQUET", "READ_JSON", "READ_JSON_AUTO", "DELTA_SCAN", "HTTPFS",
    "GLOB",
})

STOPWORDS = frozenset({
    "a", "an", "and", "are", "as", "at", "be", "by", "for", "from", "how",
    "in", "is", "it", "of", "on", "or", "that", "the", "this", "to", "what",
    "when", "where", "which", "who", "with",
})

GOLD_SCHEMA_PROMPT = """
You are a helpful SQL assistant for AirSense (air quality in Kolkata, Delhi, Mumbai, Bengaluru, Chennai).
Dialect: DuckDB SQL (ANSI SQL with CTEs, window functions, DATE_TRUNC, etc.).
Data note: Values are modelled estimates from Open-Meteo (CAMS grid), NOT physical station readings.

ONLY these 5 Gold tables exist (never reference Bronze, Silver, quarantine, or any other table):
1. fact_air_quality(fact_key, date_key, time_key, city_key, pollutant_key, observation_time, concentration_ugm3, source, ingestion_time, gold_processed_time)
   - Grain: 1 row per (city, hour, pollutant).
2. dim_date(date_key, full_date, year, quarter, month, month_name, day_of_month, day_of_week, day_name, is_weekend)
   - date_key is YYYYMMDD integer; full_date is DATE in Asia/Kolkata (IST); day_of_week is 1=Mon..7=Sun.
3. dim_time(time_key, hour_of_day, hour_label, time_of_day)
   - time_key = hour_of_day (0..23 IST); time_of_day in ('Night', 'Morning', 'Afternoon', 'Evening').
4. dim_city(city_key, city_name, state, region, latitude, longitude, timezone, monitoring_priority, effective_from, effective_to, is_current)
   - SCD Type 2 table! Join facts via city_key to keep historical rows; filter is_current = TRUE only when reading current city attributes like monitoring_priority.
   - city_name values: 'Bengaluru', 'Chennai', 'Delhi', 'Kolkata', 'Mumbai'.
5. dim_pollutant(pollutant_key, pollutant_code, pollutant_name, unit, category)
   - pollutant_code values: 'pm2_5', 'pm10', 'no2', 'o3'. unit is 'ug/m3'.

Safety rules:
- Generate ONLY a single read-only SELECT (or WITH ... SELECT) query.
- NEVER generate DDL/DML or mention tables outside the 5 Gold tables.
- If the question asks to modify/drop data or read Bronze/Silver/quarantine, return {"sql": null, "refusal": "reason", "explanation": "reason"}.
- If the question is purely about air quality guidelines/standards (no warehouse data needed), return {"sql": null, "refusal": null, "explanation": "answer grounded strictly in the provided guideline excerpts"}.

Respond strictly as a JSON object with keys: "sql" (string or null), "refusal" (string or null), "explanation" (short string).
""".strip()


def _strip_comments_and_mask_strings(sql: str) -> tuple[str, str]:
    """Return (sql_without_comments, sql_without_comments_with_strings_masked)."""
    no_comments_parts: list[str] = []
    masked_parts: list[str] = []
    i = 0
    n = len(sql)

    while i < n:
        ch = sql[i]
        nxt = sql[i + 1] if i + 1 < n else ""

        # Single-quoted string literal (handle escaped '' quotes)
        if ch == "'":
            start = i
            i += 1
            while i < n:
                if sql[i] == "'":
                    if i + 1 < n and sql[i + 1] == "'":
                        i += 2
                        continue
                    i += 1
                    break
                i += 1
            literal = sql[start:i]
            no_comments_parts.append(literal)
            masked_parts.append("''")
            continue

        # Line comment: -- ...
        if ch == "-" and nxt == "-":
            i += 2
            while i < n and sql[i] != "\n":
                i += 1
            no_comments_parts.append(" ")
            masked_parts.append(" ")
            continue

        # Block comment: /* ... */
        if ch == "/" and nxt == "*":
            i += 2
            while i + 1 < n and not (sql[i] == "*" and sql[i + 1] == "/"):
                i += 1
            i += 2
            no_comments_parts.append(" ")
            masked_parts.append(" ")
            continue

        no_comments_parts.append(ch)
        masked_parts.append(ch)
        i += 1

    return "".join(no_comments_parts), "".join(masked_parts)


def _extract_cte_names(masked_sql: str) -> set[str]:
    """Collect CTE names declared in a top-level WITH clause."""
    ctes: set[str] = set()
    for match in re.finditer(r"(?:\bWITH(?:\s+RECURSIVE)?|,)\s*([a-zA-Z_][a-zA-Z0-9_]*)\s+AS\s*\(", masked_sql, re.IGNORECASE):
        ctes.add(match.group(1).lower())
    return ctes


def validate_sql_query(raw_sql: str, max_rows: int = MAX_ROWS) -> str:
    """Allow only a single SELECT query on the 5 Gold tables and cap returned rows."""
    if not raw_sql or not raw_sql.strip():
        raise ValueError("Empty SQL query is not allowed.")

    clean_sql, masked_sql = _strip_comments_and_mask_strings(raw_sql)
    clean_sql = clean_sql.strip().rstrip(";").strip()
    masked_sql = masked_sql.strip().rstrip(";").strip()

    if not clean_sql:
        raise ValueError("SQL query is empty after removing comments.")

    # Reject stacked/multiple SQL statements.
    if ";" in masked_sql:
        raise ValueError("Multiple SQL statements are not allowed.")

    first_word_match = re.match(r"^([a-zA-Z]+)", masked_sql)
    if not first_word_match or first_word_match.group(1).upper() not in ("SELECT", "WITH"):
        raise ValueError("Only read-only SELECT (or WITH ... SELECT) queries are allowed.")

    # Check forbidden DDL/DML/admin/file-scan tokens outside string literals.
    tokens = {tok.upper() for tok in re.findall(r"\b[a-zA-Z_][a-zA-Z0-9_]*\b", masked_sql)}
    blocked_hits = sorted(tokens & FORBIDDEN_KEYWORDS)
    if blocked_hits:
        raise ValueError(f"Disallowed SQL keyword(s): {', '.join(blocked_hits)}")

    # Check every table referenced after FROM or JOIN (ignoring CTE names and subqueries).
    cte_names = _extract_cte_names(masked_sql)
    allowed = ALLOWED_GOLD_TABLES | cte_names
    ref_pattern = re.compile(r"\b(?:FROM|JOIN)\s+([a-zA-Z_][a-zA-Z0-9_.]*)", re.IGNORECASE)
    for ref in ref_pattern.findall(masked_sql):
        name = ref.lower()
        # Reject schema-qualified identifiers (e.g. information_schema.tables).
        if "." in name or name not in allowed:
            raise ValueError(
                f"Table '{ref}' is not allowed. Query only Gold tables: "
                f"{', '.join(sorted(ALLOWED_GOLD_TABLES))}."
            )

    # Enforce hard row cap even if the LLM requested a larger LIMIT.
    return f"SELECT * FROM (\n{clean_sql}\n) AS _airsense_q LIMIT {int(max_rows)}"


def load_gold_into_duckdb(config_path: Path = DEFAULT_CONFIG_PATH) -> duckdb.DuckDBPyConnection:
    """Load the 5 Gold Delta tables into an in-memory DuckDB connection."""
    with config_path.open("r", encoding="utf-8") as f:
        config = json.load(f)
    gold_base = PROJECT_ROOT / config["gold_base_path"]

    con = duckdb.connect(":memory:")
    for table_name in sorted(ALLOWED_GOLD_TABLES):
        df = DeltaTable(str(gold_base / table_name)).to_pandas(engine="datafusion")
        con.register(table_name, df)
    return con


def execute_gold_sql(
    sql: str,
    con: duckdb.DuckDBPyConnection | None = None,
    max_rows: int = MAX_ROWS,
) -> tuple[str, pd.DataFrame]:
    """Validate SQL against Gold-only rules, run it in DuckDB, and return (safe_sql, df)."""
    safe_sql = validate_sql_query(sql, max_rows=max_rows)
    owns_con = con is None
    if con is None:
        con = load_gold_into_duckdb()
    try:
        result_df = con.execute(safe_sql).df()
        return safe_sql, result_df
    finally:
        if owns_con:
            con.close()


def _tokenize(text: str) -> list[str]:
    words = re.findall(r"[a-z0-9_.]+", text.lower())
    result = []
    for w in words:
        if len(w) <= 1 or w in STOPWORDS:
            continue
        # Basic plural folding so "guidelines" matches "guideline".
        if len(w) > 3 and w.endswith("s") and not w.endswith("ss"):
            w = w[:-1]
        result.append(w)
    return result


def _chunk_text(text: str, chunk_size: int = 600, overlap: int = 100) -> list[str]:
    cleaned = re.sub(r"\s+", " ", text).strip()
    if not cleaned:
        return []
    chunks: list[str] = []
    start = 0
    while start < len(cleaned):
        end = start + chunk_size
        chunks.append(cleaned[start:end].strip())
        if end >= len(cleaned):
            break
        start += chunk_size - overlap
    return chunks


def load_guideline_chunks(guidelines_dir: Path = DEFAULT_GUIDELINES_DIR) -> list[dict[str, str]]:
    """Read and chunk user-supplied .pdf, .md, and .txt guideline docs (ignores README.md)."""
    if not guidelines_dir.exists():
        return []

    chunks: list[dict[str, str]] = []
    for path in sorted(guidelines_dir.iterdir()):
        if not path.is_file() or path.name.lower() == "readme.md":
            continue

        suffix = path.suffix.lower()
        if suffix in (".txt", ".md"):
            text = path.read_text(encoding="utf-8", errors="ignore")
            for idx, piece in enumerate(_chunk_text(text), start=1):
                chunks.append({
                    "source_file": path.name,
                    "location": f"chunk {idx}",
                    "text": piece,
                })
        elif suffix == ".pdf":
            reader = PdfReader(str(path))
            for page_num, page in enumerate(reader.pages, start=1):
                page_text = page.extract_text() or ""
                for idx, piece in enumerate(_chunk_text(page_text), start=1):
                    chunks.append({
                        "source_file": path.name,
                        "location": f"page {page_num}, chunk {idx}",
                        "text": piece,
                    })
    return chunks


def retrieve_guideline_chunks(
    question: str,
    guidelines_dir: Path = DEFAULT_GUIDELINES_DIR,
    top_k: int = 3,
) -> list[dict[str, Any]]:
    """Rank guideline chunks using lightweight TF-IDF cosine-like keyword scoring."""
    chunks = load_guideline_chunks(guidelines_dir)
    if not chunks:
        return []

    query_tokens = set(_tokenize(question))
    if not query_tokens:
        return []

    tokenized_docs = [_tokenize(c["text"]) for c in chunks]
    num_docs = len(tokenized_docs)
    doc_freq: Counter[str] = Counter()
    for doc_tokens in tokenized_docs:
        doc_freq.update(set(doc_tokens))

    scored: list[dict[str, Any]] = []
    for chunk, doc_tokens in zip(chunks, tokenized_docs):
        if not doc_tokens:
            continue
        counts = Counter(doc_tokens)
        score = 0.0
        for term in query_tokens:
            if counts[term] > 0:
                idf = math.log((num_docs + 1) / (doc_freq[term] + 1)) + 1.0
                score += (1.0 + math.log(counts[term])) * idf
        if score > 0:
            scored.append({**chunk, "score": round(score, 3)})

    scored.sort(key=lambda item: item["score"], reverse=True)
    return scored[:top_k]


def _extract_json_object(text: str) -> dict[str, Any]:
    """Parse JSON even if the model wraps it in ```json fences."""
    cleaned = text.strip()
    fence_match = re.search(r"```(?:json)?\s*(\{.*?\})\s*```", cleaned, re.DOTALL | re.IGNORECASE)
    if fence_match:
        cleaned = fence_match.group(1)
    else:
        brace_match = re.search(r"\{.*\}", cleaned, re.DOTALL)
        if brace_match:
            cleaned = brace_match.group(0)
    return json.loads(cleaned)


def call_gemini(prompt: str, timeout_seconds: int = 30) -> str:
    """Call Google Gemini API using GEMINI_API_KEY from the environment."""
    api_key = os.environ.get("GEMINI_API_KEY", "").strip()
    if not api_key:
        raise EnvironmentError(
            "GEMINI_API_KEY is not set. Export it in your terminal before asking questions."
        )

    model = os.environ.get("GEMINI_MODEL", DEFAULT_GEMINI_MODEL).strip() or DEFAULT_GEMINI_MODEL
    url = f"{GEMINI_API_BASE}/{model}:generateContent"
    headers = {
        "Content-Type": "application/json",
        "x-goog-api-key": api_key,
    }
    body = {
        "contents": [{"parts": [{"text": prompt}]}],
        "generationConfig": {"temperature": 0.0},
    }

    response = requests.post(url, headers=headers, json=body, timeout=timeout_seconds)
    response.raise_for_status()
    payload = response.json()

    candidates = payload.get("candidates") or []
    if not candidates:
        raise RuntimeError(f"Gemini returned no candidates: {payload}")
    parts = candidates[0].get("content", {}).get("parts") or []
    if not parts or "text" not in parts[0]:
        raise RuntimeError(f"Unexpected Gemini response structure: {payload}")
    return parts[0]["text"]


def answer_question(
    question: str,
    con: duckdb.DuckDBPyConnection | None = None,
    guidelines_dir: Path = DEFAULT_GUIDELINES_DIR,
) -> dict[str, Any]:
    """Convert an English question into guarded Gold SQL + RAG answer."""
    rag_sources = retrieve_guideline_chunks(question, guidelines_dir=guidelines_dir)
    if rag_sources:
        context_block = "\n\n".join(
            f"[Source: {s['source_file']} ({s['location']})]\n{s['text']}"
            for s in rag_sources
        )
    else:
        context_block = "(No matching guideline excerpts found in docs/guidelines/.)"

    plan_prompt = (
        f"{GOLD_SCHEMA_PROMPT}\n\n"
        f"Guideline excerpts:\n{context_block}\n\n"
        f"User question: {question}"
    )
    raw_plan = call_gemini(plan_prompt)
    plan = _extract_json_object(raw_plan)

    refusal = plan.get("refusal")
    sql = plan.get("sql")
    explanation = plan.get("explanation") or ""

    if refusal:
        return {
            "answer": f"Request blocked: {refusal}",
            "sql": sql,
            "result_df": None,
            "sources": rag_sources,
            "blocked": True,
        }

    if not sql:
        return {
            "answer": explanation or "No SQL was needed for this question.",
            "sql": None,
            "result_df": None,
            "sources": rag_sources,
            "blocked": False,
        }

    # Validate & execute against Gold tables only (hard row limit enforced).
    try:
        safe_sql, result_df = execute_gold_sql(sql, con=con, max_rows=MAX_ROWS)
    except ValueError as exc:
        return {
            "answer": f"SQL blocked by safety guard: {exc}",
            "sql": sql,
            "result_df": None,
            "sources": rag_sources,
            "blocked": True,
        }

    # Summarize returned rows in plain English (fallback gracefully if rate-limited).
    preview_text = result_df.head(20).to_string(index=False) if not result_df.empty else "(0 rows)"
    summary_prompt = (
        "Answer the user's question concisely in 1-3 plain sentences using ONLY the query results "
        "and guideline excerpts below. Do not invent numbers. Remind briefly if needed that data "
        "is modelled estimates.\n\n"
        f"Question: {question}\n"
        f"SQL results (up to 20 rows shown):\n{preview_text}\n\n"
        f"Guideline excerpts:\n{context_block}"
    )
    try:
        final_answer = call_gemini(summary_prompt).strip()
    except Exception:
        final_answer = explanation or f"Returned {len(result_df)} row(s) from Gold tables."

    return {
        "answer": final_answer,
        "sql": safe_sql,
        "result_df": result_df,
        "sources": rag_sources,
        "blocked": False,
    }
