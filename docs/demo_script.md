# AirSense: 2-Minute Demo Script

Keep two things open before starting:
1. A terminal in `/Users/harshit/airsense` (with `.venv` activated).
2. The Streamlit dashboard running (`streamlit run dashboard/app.py`).

---

### 0:00 – 0:20 | Problem & Architecture
> "I built **AirSense**, an end-to-end air quality data pipeline covering five Indian cities — Kolkata, Delhi, Mumbai, Bengaluru, and Chennai. It uses a **Medallion architecture** in PySpark and Delta Lake: raw API snapshots land in Bronze, Silver cleans and quarantines bad data, Gold models a star schema with SCD Type 2 history, and a Streamlit dashboard plus a guarded AI assistant sit on top."

*(Briefly show the architecture diagram in `README.md` and point out the modelled-estimates disclaimer.)*

### 0:20 – 0:45 | Bronze → Silver → Gold Pipeline (`run_pipeline.py`)
> "On the first run, `ingest_bronze.py` pulls 90 days of hourly `pm2_5`, `pm10`, `no2`, and `ozone` from the Open-Meteo API in `Asia/Kolkata`, excluding future forecast hours, with timeouts, retries, and exponential backoff. On later runs it only fetches new hours with a 6-hour overlap so late API revisions are caught."
>
> "Then `clean_silver.py` keeps the latest row per city and hour using a `row_number()` window, checks for nulls, negatives, invalid dates, and missing hours, sends bad rows to a quarantine table with reasons, and uses Delta `MERGE` so reruns create zero duplicates."
>
> "In my latest run (`49.32s`), `10,880` Bronze rows reconciled cleanly to `10,810` Silver rows, `70` overlap duplicates dropped, `0` quarantined, and `43,240` Gold fact rows (`10,810 × 4` pollutants), with all 4 SQL reconciliation checks passing."

*(Optional: show `data/pipeline_last_run.json` or the terminal summary.)*

### 0:45 – 1:10 | Quarantine Proof & Star Schema
> "Because live API data can be spotless, I added a deliberately bad 8-row fixture in `tests/fixtures/bad_bronze_sample.json`. My pytest suite proves Silver picks the newer duplicate (`82.5` over `80.0`), flags a missing hour, and quarantines all 5 bad rows — including a row with combined reasons (`negative_no2_ugm3;null_o3_ugm3`)."
>
> "Gold is a star schema with grain **city × hour × pollutant**, integer surrogate keys on four dimensions, a SHA-256 `fact_key`, and **SCD Type 2** on `dim_city.monitoring_priority` so changing a city's priority preserves historical links."

### 1:10 – 1:40 | Dashboard Demo (live browser)
> "Streamlit reads the **exact same Delta tables** via the Rust-backed `deltalake` reader — no Spark JVM needed, so it loads in about a second."
> - Point to the **modelled-estimates banner** and **Last Refresh (IST)**.
> - Filter to **Delhi and Kolkata** and toggle **7-day rolling average** (note Delhi/Kolkata peak at **22:00 IST**).
> - Scroll down to **Data Quality & Pipeline Health** showing Bronze/Duplicates/Silver/Quarantine/Missing Hours and step timings.

### 1:40 – 2:00 | Guarded AI Assistant & Honest Wrap-Up
> "Finally, the **AI Assistant** tab converts English questions into SQL using Gemini's free tier, reading `GEMINI_API_KEY` from an environment variable. Every query passes through `validate_sql_query()` — single `SELECT`/`WITH` only, keyword blocklist, Gold-table allowlist, wrapped in `LIMIT 50` — and runs in an in-memory DuckDB instance holding only Gold tables. Every answer shows the SQL and cites any matching PDFs placed in `docs/guidelines/`. I also built a 30-question evaluation suite verified against Gold; once I add my API key and official PDFs, I'll record the live LLM accuracy and wrap up."
