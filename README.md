# AirSense

An end-to-end air quality data pipeline, star-schema warehouse, SQL analytics suite, Streamlit dashboard, and guarded AI assistant for **Kolkata, Delhi, Mumbai, Bengaluru, and Chennai**.

> **Data disclaimer:** All air quality readings in AirSense come from the Open-Meteo Air Quality API (Copernicus CAMS atmospheric model grid). They are **modelled estimates**, **not** physical ground monitoring station readings.

## Architecture Diagram

```mermaid
flowchart LR
    API["Open-Meteo Air Quality API<br/>(Asia/Kolkata, 5 cities)"] --> Bronze["Bronze Delta Table<br/>data/bronze/air_quality<br/>(append-only raw history)"]
    Bronze --> Silver["Silver Delta Table<br/>data/silver/air_quality<br/>(typed, deduped, MERGE)"]
    Bronze --> Quarantine["Quarantine Delta Table<br/>data/silver/quarantine<br/>(bad rows + reason)"]
    Silver --> Gold["Gold Star Schema<br/>data/gold/*<br/>(fact + 4 dims, SCD Type 2)"]
    Gold --> SQL["Spark SQL Analytics<br/>sql/analytics.sql<br/>sql/reconciliation.sql"]
    Bronze --> SQL
    Silver --> SQL
    Quarantine --> SQL
    Gold --> Dashboard["Streamlit Dashboard<br/>dashboard/app.py<br/>(deltalake + Altair)"]
    Gold --> DuckDB["In-Memory DuckDB<br/>(read-only, Gold only)"]
    Docs["Guideline Summaries<br/>docs/guidelines/*<br/>(WHO 2021 + CPCB NAAQS)"] --> RAG["TF-IDF RAG Retriever<br/>src/ai_assistant.py"]
    User["User Question"] --> AI["AI Assistant Chat Tab<br/>(Gemini API via env var)"]
    AI --> DuckDB
    RAG --> AI
```

## Project Environment (Verified)

| Component | Version / Location |
| --- | --- |
| OS | macOS 26.2 (Darwin 25.2.0, `arm64`) |
| Python | `3.13.7` (`/opt/homebrew/bin/python3`) |
| Java | OpenJDK `25.0.2` (`/opt/homebrew/opt/openjdk`) |
| PySpark | `4.3.0` |
| Delta Lake (`delta-spark`) | `4.5.0` (`io.delta:delta-spark_4.3_2.13:4.5.0`) |
| Lightweight Delta reader (`deltalake`) | `1.7.0` (`engine="datafusion"`) |
| SQL engine for AI chat (`duckdb`) | `2.0.1` |
| Dashboard (`streamlit`) | `1.69.0` |
| Other packages | `requests==2.34.2`, `pytest==9.2.0`, `pypdf==7.4.2` |

## Folder Structure

```text
airsense/
├── config/
│   └── cities.json               # City coords, monitoring priority (SCD2), pollutants, paths
├── dashboard/
│   ├── app.py                    # Streamlit app (Dashboard + AI Assistant tabs)
│   └── requirements.txt          # Lightweight deps for Streamlit Community Cloud
├── data/                         # Delta table snapshot (bronze, silver, gold, last-run JSON)
├── docs/
│   ├── demo_script.md            # 2-minute walkthrough script
│   ├── interview_qa.md           # 20 interview questions grounded in the actual code
│   ├── scheduling.md             # macOS cron and launchd daily scheduling guide
│   ├── sql_explanations.md       # Line-by-line guide for all 9 SQL queries
│   ├── star_schema.md            # Gold star schema Mermaid ER diagram & SCD2 notes
│   └── guidelines/
│       ├── README.md             # Instructions to add extra PDF/MD/TXT guideline docs
│       ├── who_2021_guidelines.md
│       └── cpcb_india_naaqs_aqi.md
├── sql/
│   ├── analytics.sql             # 5 Spark SQL analytics queries
│   └── reconciliation.sql        # 4 Bronze/Silver/Quarantine/Gold audit queries
├── src/
│   ├── verify_delta.py           # Step 0 smoke test (Spark + Delta write/read)
│   ├── spark_session.py          # Shared SparkSession helper (Delta + JAVA_HOME + slf4j fix)
│   ├── ingest_bronze.py          # Step 1: Open-Meteo API -> Bronze Delta
│   ├── clean_silver.py           # Step 2: Clean, window dedup, quarantine, MERGE -> Silver
│   ├── build_gold.py             # Step 3: Star schema + SCD Type 2 + RI checks -> Gold
│   ├── run_sql_analytics.py      # Step 4: Execute Spark SQL analytics & reconciliation
│   ├── run_pipeline.py           # Step 5: End-to-end orchestrator (stop-on-failure + timings)
│   ├── ai_assistant.py           # Step 7: Gemini Text-to-SQL + Gold guardrails + RAG
│   └── eval_ai_assistant.py      # Step 7: 30-question evaluation harness
├── tests/
│   ├── fixtures/
│   │   └── bad_bronze_sample.json # Deliberately bad sample proving quarantine works
│   ├── test_bronze.py
│   ├── test_pipeline.py
│   ├── test_silver_gold.py
│   ├── test_ai_assistant.py
│   └── ai_eval_questions.json
├── .env.example
├── .gitignore
├── README.md
└── requirements.txt
```

## Setup Steps

1. **Create and activate the virtual environment:**

   ```bash
   python3 -m venv .venv
   source .venv/bin/activate
   ```

2. **Install dependencies:**

   ```bash
   pip install -r requirements.txt
   ```

3. **Set `JAVA_HOME`** (Homebrew's OpenJDK is not auto-detected by macOS's `java_home`):

   ```bash
   export JAVA_HOME="/opt/homebrew/opt/openjdk"
   export PATH="$JAVA_HOME/bin:$PATH"
   ```

   (`src/spark_session.py` also falls back to `/opt/homebrew/opt/openjdk` automatically if `JAVA_HOME` is unset.)

4. **Verify Spark + Delta Lake (optional smoke check):**

   ```bash
   python src/verify_delta.py
   ```

5. **Run the full pipeline (Bronze → Silver → Gold → SQL Reconciliation):**

   ```bash
   python src/run_pipeline.py
   ```

   - First run loads the past **90 days** up to the current `Asia/Kolkata` hour.
   - Later runs fetch only new hours with a **6-hour overlap**, deduplicate in Silver, `MERGE` without duplicates, update Gold, and assert all 4 reconciliation checks return `PASS`.
   - Run summary is saved to `data/pipeline_last_run.json`.

6. **Run the Spark SQL analytics report:**

   ```bash
   python src/run_sql_analytics.py
   ```

7. **Run unit and integration tests:**

   ```bash
   pytest -v tests
   ```

8. **Launch the Streamlit dashboard:**

   ```bash
   streamlit run dashboard/app.py
   ```

9. **Enable the AI Assistant (optional, free tier):**

   Copy the variable names from `.env.example` and export your Google AI Studio key in your shell (never commit keys):

   ```bash
   export GEMINI_API_KEY="your_key_from_google_ai_studio"
   # Optional override (defaults to gemini-3.8-flash):
   export GEMINI_MODEL="gemini-3.8-flash"
   ```

   Verified summary docs for WHO (2021) and CPCB India (2009 NAAQS & AQI) are already included in `docs/guidelines/`. You can drop additional official `.pdf`, `.md`, or `.txt` files there anytime. To measure live accuracy across all 30 questions:

   ```bash
   python src/eval_ai_assistant.py
   ```

10. **Schedule daily runs:** see [docs/scheduling.md](docs/scheduling.md) for macOS `cron` and `launchd` instructions.

## Data Model

### Medallion Layers
- **Bronze (`data/bronze/air_quality`):** append-only raw hourly observations (`pm2_5`, `pm10`, `nitrogen_dioxide`, `ozone`), API coordinates/timezone, `source`, and UTC `ingestion_time`.
- **Silver (`data/silver/air_quality`):** typed and standardised (`pm2_5_ugm3`, `pm10_ugm3`, `no2_ugm3`, `o3_ugm3`), UTC `observation_time` plus explicit IST `observation_date` and `observation_hour`, latest row per `(city, observation_time)` via `row_number()`, upserted with Delta `MERGE`.
- **Quarantine (`data/silver/quarantine`):** bad rows (null/invalid keys, null or negative pollutants) with semicolon-separated `quarantine_reason`, merged using null-safe `<=>`.
- **Gold (`data/gold/*`):** star schema at grain **one row per `(city, hour, pollutant)`** (full ER diagram and SCD Type 2 notes in [docs/star_schema.md](docs/star_schema.md)).

### Gold Star Schema ER Diagram

```mermaid
erDiagram
    DIM_DATE ||--o{ FACT_AIR_QUALITY : "date_key"
    DIM_TIME ||--o{ FACT_AIR_QUALITY : "time_key"
    DIM_CITY ||--o{ FACT_AIR_QUALITY : "city_key"
    DIM_POLLUTANT ||--o{ FACT_AIR_QUALITY : "pollutant_key"

    FACT_AIR_QUALITY {
        string fact_key PK "SHA-256 hash of grain"
        int date_key FK
        int time_key FK
        int city_key FK
        int pollutant_key FK
        timestamp observation_time "UTC instant"
        double concentration_ugm3
        string source
        timestamp ingestion_time "UTC"
        timestamp gold_processed_time "UTC"
    }

    DIM_DATE {
        int date_key PK "YYYYMMDD (IST)"
        date full_date
        int year
        int quarter
        int month
        string month_name
        int day_of_month
        int day_of_week "ISO 1=Mon..7=Sun"
        string day_name
        boolean is_weekend
    }

    DIM_TIME {
        int time_key PK "0..23 (IST hour)"
        int hour_of_day
        string hour_label "00:00..23:00"
        string time_of_day
    }

    DIM_CITY {
        int city_key PK "Surrogate key"
        string city_name "Natural key"
        string state
        string region
        double latitude
        double longitude
        string timezone
        string monitoring_priority "SCD Type 2 tracked"
        timestamp effective_from "UTC"
        timestamp effective_to "UTC, NULL if current"
        boolean is_current
    }

    DIM_POLLUTANT {
        int pollutant_key PK "Surrogate key 1..4"
        string pollutant_code "pm2_5, pm10, no2, o3"
        string pollutant_name
        string unit "ug/m3"
        string category "Particulate or Gas"
    }
```

## Latest Pipeline Snapshot (Verified 2026-12-23 00:54 IST)

- **Bronze:** `10,880` raw rows (`70` overlapping duplicates from repeated runs)
- **Silver:** `10,810` clean hourly rows (`0` quarantined, `0` missing hours)
- **Gold:** `92` dates, `24` hours, `5` cities, `4` pollutants, `43,240` fact rows (`10,810 × 4`)
- **Reconciliation:** `4/4 PASS` (zero row-count drift, `0.0` mean diff, `0` orphan FKs)
- **Automated tests:** `8` pipeline/Bronze/Silver/Gold tests passed (`pytest` in Step 5) and `17` AI guardrail/RAG tests passed (`pytest` in Step 7).

## List of Screenshots (to capture locally)

No screenshots are committed yet. After running `streamlit run dashboard/app.py`, capture these for your portfolio/README:

1. **Dashboard Overview & Disclaimer** — title banner showing the modelled-estimates notice, top KPIs, and `Last Refresh` timestamp in IST.
2. **PM2.5 Trends (Daily & 7-Day Rolling)** — line chart with dashed CPCB 30 and 60 µg/m³ reference thresholds filtered to multiple cities.
3. **City Comparison & Hourly Profile** — horizontal bar chart, comparison table with SCD Type 2 `Priority (SCD2)` column, and expanded IST hourly chart.
4. **Data Quality & Pipeline Health** — Bronze/Duplicates/Silver/Quarantined/Missing Hours cards, Gold reconciliation note, and step timing table.
5. **AI Assistant Tab** — a natural-language question showing the generated Gold-only `SELECT` SQL block, capped result table, and cited guideline excerpt (plus one blocked request example).
6. **Bad-Data Quarantine Test Output** — terminal capture of `pytest -v -s tests/test_silver_gold.py` showing the 5 quarantined reasons.

## Limitations

- **Modelled estimates, not ground sensors:** Open-Meteo serves Copernicus CAMS model-grid forecasts/estimates (snapped to the nearest grid cell, e.g., Bengaluru `12.9716, 77.5946` snaps to `13.0, 77.600006`), so readings can differ from CPCB physical monitors.
- **~90-day API window:** The standard Open-Meteo Air Quality endpoint only retains roughly 90 days of history on the free tier.
- **Partial edge days:** The first backfill day (`2026-09-23` starting `23:00` IST) and the latest partial day (`2026-12-23` at `00:00` IST) contain only 1 hour, which slightly shifts unweighted averages of daily averages (visible in the dashboard's `100.5 µg/m³` Delhi average vs. the hourly average `97.64 µg/m³`).
- **Single-node local execution:** Runs on `local[*]` Spark with local disk storage (`data/`); `cron` skips jobs when a laptop sleeps.
- **Live 30-question AI evaluation pending:** Live LLM accuracy across the 30-question suite has **not** been measured yet (`NOT RUN`) to avoid exhausting Gemini free-tier quota during setup; run `python src/eval_ai_assistant.py` when ready.
- **SQL validator uses regex, not a full AST parser:** It blocks DDL/DML, comments, stacked queries, schema prefixes, and non-Gold tables, but a full SQL AST parser (like `sqlglot`) would harden edge cases further in production.

## Future Work

- **Add ground-station data** (e.g., CPCB/OpenAQ) to compare modelled estimates against physical sensors.
- **Full orchestration & CI:** run `run_pipeline.py` on Airflow, Dagster, or GitHub Actions with Slack/email alerts and automated `pytest` CI checks.
- **Weight daily averages** by `hourly_readings` (or exclude partial edge days with `< 18` hours) in headline KPIs.
- **Delta table maintenance:** schedule `OPTIMIZE`, `ZORDER`, and `VACUUM` as history grows, and partition if data scales beyond single-node sizes.
- **Complete live AI evaluation:** run `python src/eval_ai_assistant.py` with a Gemini key (or paid quota) to record the 30-question accuracy score, and upgrade RAG to hybrid/embedding search if document count grows.
- **SQL AST validation:** replace the regex-based validator with `sqlglot` AST inspection plus DuckDB read-only sandboxing.
- **Containerize & deploy:** package with Docker and move Delta storage to S3/ADLS/GCS with proper authentication.

## Extra Docs

- [2-Minute Demo Script](docs/demo_script.md)
- [20 Interview Questions & Answers](docs/interview_qa.md)
- [SQL Line-by-Line Explanations](docs/sql_explanations.md)
- [Gold Star Schema ER Diagram](docs/star_schema.md)
- [Daily Scheduling Guide](docs/scheduling.md)
