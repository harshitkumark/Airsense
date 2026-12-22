# AirSense: 20 Interview Questions & Simple Answers

Every answer below is grounded in the actual AirSense codebase.

### 1. Why did you choose a Medallion (Bronze / Silver / Gold) architecture?
Each layer has one clear job: Bronze (`data/bronze/air_quality`) keeps untouched raw API snapshots for audit and reprocessing; Silver (`data/silver/air_quality`) cleans, deduplicates, and quarantines bad data; Gold (`data/gold/*`) reshapes data into a star schema built for fast SQL analytics and dashboards.

### 2. Why is Bronze append-only instead of `overwrite`?
Because `ingest_bronze.py` re-fetches a 6-hour overlap (`overlap_hours: 6`) to catch revised values. Appending preserves both the old and new snapshots with UTC `ingestion_time`, giving Silver a full history to pick the latest version.

### 3. How does incremental ingestion work without losing data?
`get_latest_times_by_city()` reads `max(time)` per city from Bronze. On the first run it fetches `initial_load_days: 90` back. On later runs it subtracts `overlap_hours: 6` from `latest_time` and fetches up to the current `Asia/Kolkata` hour, trimming any future forecast hours (`row_dt > window_end`).

### 4. Why did you define an explicit `BRONZE_SCHEMA` in `ingest_bronze.py`?
If an API batch ever returned all `null`s for one pollutant, Spark would fail to infer its data type. Locking `pm2_5`, `pm10`, `nitrogen_dioxide`, and `ozone` to `DoubleType` prevents schema errors and drift across runs.

### 5. How do you handle flaky API calls safely?
`fetch_city_payload()` uses `requests.Session.get()` with a `30s` timeout and up to `3` retries with exponential backoff (`2s, 4s...`). It retries temporary failures (timeouts, connection errors, HTTP `429` and `5xx`) and fails fast on non-retryable `4xx` errors like HTTP `400`, verified with mocked tests in `tests/test_bronze.py`.

### 6. Why did you use `try_to_timestamp` and `try_cast` in `clean_silver.py`?
PySpark 4.3 runs in ANSI mode by default, where a bad string like `"not-a-timestamp"` crashes `to_timestamp()`. `try_to_timestamp()` returns `NULL` instead, so Silver routes the bad row cleanly into quarantine with reason `null_or_invalid_time`.

### 7. Why store `observation_time` in UTC while keeping `observation_date` and `observation_hour` in IST?
`to_utc_timestamp(local_ts_expr, tz_col)` stores a true UTC instant (no misleading fake timezone). Keeping explicit `observation_date` and `observation_hour` in `Asia/Kolkata` prevents off-by-5.5-hour bugs in daily averages and "worst hours of the day" queries.

### 8. Why use a `row_number()` window instead of `dropDuplicates()`?
`dropDuplicates()` keeps an arbitrary row. Our window partitions by `(city, observation_time)` and orders by `ingestion_time DESC NULLS LAST` (with deterministic pollutant tie-breakers), guaranteeing we always keep the newest snapshot.

### 9. Why route null/invalid keys to quarantine before deduplication?
If two unrelated bad rows both have `observation_time = NULL` for the same city, partitioning by `(city, observation_time)` would collapse them together and lose one. Filtering `bad_key_df` first sends every invalid-key row straight to quarantine.

### 10. How do you keep Silver and Quarantine idempotent on reruns?
Both use Delta `MERGE`. Silver matches on `(city, observation_time)` and updates only when `source.ingestion_time > target.ingestion_time`. Quarantine uses null-safe equality (`<=>`) on `(city, raw_time, ingestion_time, quarantine_reason)` so even rows with `NULL` keys never duplicate on reruns.

### 11. How do you detect missing hours?
`find_missing_hours()` finds each city's min and max `observation_time`, generates the full expected timeline with `sequence(min_ts, max_ts, INTERVAL 1 HOUR)` + `explode()`, and runs a `left_anti` join against actual Silver hours.

### 12. Why unpivot Gold to grain `(city, hour, pollutant)` instead of 4 columns?
Adding a new pollutant later (like `so2` or `co`) only adds one row to `dim_pollutant` and new fact rows — no `ALTER TABLE` schema migration required. It also lets every query filter dynamically by `pollutant_code`.

### 13. What is the difference between a natural key and a surrogate key in `dim_city`?
`city_name` (like `'Bengaluru'`) is the natural key and can appear more than once over time. `city_key` (`1`, `6`, ...) is the integer surrogate key that uniquely identifies one historical version of that city.

### 14. How does your SCD Type 2 implementation work in `build_gold.py`?
When a city's `monitoring_priority` changes in `config/cities.json`, `upsert_dim_city_scd2()` expires the old row (`is_current = False`, `effective_to = change_ts`) using Delta `MERGE` and appends a new row with a new `city_key` (`max_key + row_number()`), `effective_from = change_ts`, `effective_to = NULL`, and `is_current = True`. Facts join on `[effective_from, effective_to)`, so historical readings stay linked to the priority that applied back then.

### 15. How do you prevent duplicate counts when querying an SCD Type 2 dimension?
In `sql/analytics.sql` (`city_ranking`) and `dashboard/app.py`, historical facts join to `dim_city` by `city_key` (never by `is_current = TRUE`, which would drop old facts), and the current `monitoring_priority` is joined separately from a `WHERE is_current = TRUE` CTE/subset.

### 16. What is the difference between `RANK()`, `DENSE_RANK()`, and `ROW_NUMBER()` in your SQL?
All three rank rows inside a window. On ties (`100, 100, 90`), `RANK()` gives `1, 1, 3`, `DENSE_RANK()` gives `1, 1, 2`, and `ROW_NUMBER()` breaks ties into `1, 2, 3`. We use `RANK()`/`DENSE_RANK()` in `city_ranking` and `ROW_NUMBER()` in `worst_hours_of_day` and Silver deduplication.

### 17. How did you prove no data was lost or changed between Bronze, Silver, and Gold?
`sql/reconciliation.sql` checks four things: (1) `bronze_total = silver + quarantine + duplicates`, (2) `gold_fact_rows = silver * 4` per city via `FULL OUTER JOIN`, (3) mean of every pollutant in Silver equals Gold (`abs_diff = 0.0`), and (4) `0` orphan foreign keys across all four dimensions. `run_pipeline.py` fails immediately if any check isn't `PASS`.

### 18. Why did you hit a `slf4j-api` issue and a Homebrew Java issue, and how did you solve them?
Homebrew installs OpenJDK 25 outside `/Library/Java/JavaVirtualMachines`, so `spark_session.py` sets `JAVA_HOME=/opt/homebrew/opt/openjdk` when unset (and sets `PYSPARK_PYTHON` to `.venv`). Second, `~/.m2/repository` had a POM-only `slf4j-api:2.0.13` entry without a JAR; since PySpark 4.3 already bundles `slf4j-api-2.0.17.jar`, setting `spark.jars.excludes=org.slf4j:slf4j-api` fixed it cleanly without editing global caches.

### 19. Why does Streamlit use `deltalake` (and the AI chat use DuckDB) instead of PySpark?
PySpark is built for large batch ETL, and starting a JVM takes seconds. The Rust-backed `deltalake` reader loads the exact same Delta tables into pandas in ~1 second (`engine="datafusion"`), and in-memory DuckDB executes ANSI SQL (CTEs, windows) in milliseconds for the chat box — zero JVM overhead in the UI.

### 20. How do you secure the Text-to-SQL AI Assistant against prompt injection and data leaks?
Defense in depth inside `src/ai_assistant.py`:
1. `GEMINI_API_KEY` is read only from an environment variable and sent via the `x-goog-api-key` header (never hardcoded or put in URLs).
2. `validate_sql_query()` strips comments, rejects multiple `;` statements, allows only `SELECT`/`WITH`, blocks DDL/DML/file-scan keywords outside string literals, rejects schema prefixes and any table outside the 5 Gold tables (blocking Bronze, Silver, and Quarantine), and wraps the query in `LIMIT 50`.
3. Queries run inside an in-memory DuckDB connection that only registers the 5 Gold tables — even if a validator rule were bypassed, Bronze/Silver/external files aren't loaded there.
4. For guideline questions, TF-IDF RAG cites exact filenames and page/chunk excerpts from `docs/guidelines/`, refusing to fabricate sources.
