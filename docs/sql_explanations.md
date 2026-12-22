# AirSense Spark SQL Line-by-Line Guide

This file explains every query in [analytics.sql](../sql/analytics.sql) and [reconciliation.sql](../sql/reconciliation.sql) in simple words for interview prep.

---

## Analytics Queries (`sql/analytics.sql`)

### 1. `daily_average_per_city`
- `WITH daily_pm25 AS (...)` — starts a CTE (named temporary result) to calculate one row per date and city before labeling it.
- `FROM fact_air_quality f` — reads the central fact table (grain: city × hour × pollutant).
- `INNER JOIN dim_date d ...` — attaches the IST calendar date (`full_date`).
- `INNER JOIN dim_city c ...` — attaches `city_name` using the historical surrogate key `city_key`.
- `INNER JOIN dim_pollutant p ...` — attaches pollutant code so we can filter by name instead of a magic number.
- `WHERE p.pollutant_code = 'pm2_5'` — keeps only PM2.5 rows.
- `GROUP BY d.full_date, c.city_name, p.pollutant_code` — collapses ~24 hourly readings into one daily row per city.
- `COUNT(*)`, `AVG(...)`, `MIN(...)`, `MAX(...)` — computes reading count and daily summary stats (`ROUND(..., 2)` keeps output readable).
- `CASE WHEN avg_pm25_ugm3 <= 30 THEN 'Good' ... ELSE 'Severe' END` — maps the daily PM2.5 average to official CPCB India 24-hour AQI categories (`<= 30`, `<= 60`, `<= 90`, `<= 120`, `<= 250`, `> 250`).
- `ORDER BY full_date DESC, avg_pm25_ugm3 DESC` — shows the most recent days and highest-pollution cities first.

### 2. `rolling_7d_pm25`
- First CTE (`daily_pm25`) — computes one unrounded daily PM2.5 average per city so the rolling average doesn't accumulate rounding errors.
- Second CTE (`rolling_calc`) — applies two window functions without collapsing rows:
  - `PARTITION BY city_name` — keeps each city's rolling average independent.
  - `ORDER BY full_date` — orders days chronologically inside each city.
  - `ROWS BETWEEN 6 PRECEDING AND CURRENT ROW` — averages the current day plus the 6 previous rows (7 days total).
  - `COUNT(*) OVER (...)` — counts how many days were actually inside that window (1–6 during the warm-up period, 7 afterward).
- Outer `SELECT` + `CASE` — labels each row `'Full 7-day window'` vs `'Warm-up (<7 days)'` so readers don't mistake Day 1's 1-day average for a full 7-day trend.

### 3. `city_ranking`
- `current_city` CTE — selects only `WHERE is_current = TRUE` from `dim_city` so SCD Type 2 history never duplicates a city when attaching its current `monitoring_priority`.
- `city_daily` CTE — rolls hourly PM2.5 up to daily averages per city (joining on `city_key` so all historical versions of a city stay grouped under `city_name`).
- `city_summary` CTE — calculates overall average, peak daily value, total days observed, and `SUM(CASE WHEN daily_avg_pm25 > 60 THEN 1 ELSE 0 END)` (conditional aggregation counting days above CPCB's `Satisfactory` ceiling of `60 µg/m³`).
- `RANK()` vs `DENSE_RANK()` — both rank cities from highest to lowest PM2.5; `RANK()` skips numbers after a tie (1, 1, 3) while `DENSE_RANK()` doesn't (1, 1, 2).
- `100.0 * cs.days_above_60_ugm3 / cs.days_observed` — multiplies by `100.0` to avoid integer division truncation.
- Outer `INNER JOIN current_city` — attaches each city's current monitoring priority.
- `CASE` — assigns the overall CPCB PM2.5 category.

### 4. `worst_hours_of_day`
- `hourly_avg` CTE — joins `fact_air_quality`, `dim_city`, `dim_time`, and `dim_pollutant`, then groups by city and IST hour (`0..23`) to average PM2.5 across all observed days.
- `ranked_hours` CTE — runs `ROW_NUMBER() OVER (PARTITION BY city_name ORDER BY avg_pm25_ugm3 DESC, hour_of_day ASC)` so every city gets a strict `1, 2, 3...` ranking of its worst hours (with `hour_of_day ASC` breaking ties consistently).
- `WHERE hour_rank_in_city <= 3` — keeps only each city's top 3 worst hours.
- `CASE` — flags rank 1 as `'Peak worst hour'` and ranks 2–3 as `'Top-3 elevated hour'`.

### 5. `week_over_week_change`
- `weekly_pm25` CTE — buckets each date into its ISO week start (Monday) using `CAST(DATE_TRUNC('week', d.full_date) AS DATE)`, counts `DISTINCT d.full_date` (to spot partial edge weeks), and averages PM2.5 per city-week.
- `wow_calc` CTE — uses `LAG(avg_pm25_ugm3) OVER (PARTITION BY city_name ORDER BY week_start)` to pull the prior week's average onto the current row.
- `avg_pm25_ugm3 - prev_week_pm25` — absolute week-over-week change in `µg/m³`.
- `CASE WHEN prev_week_pm25 IS NULL OR prev_week_pm25 = 0 THEN NULL ELSE ...` — safely computes percent change without dividing by zero or failing on the first week.
- Trend `CASE` — classifies each week as `'Baseline (no prior week)'`, `'Worsened'`, `'Improved'`, or `'Flat'`.
- Completeness `CASE` — flags weeks with fewer than 7 days as `'Partial week'` so incomplete edge weeks aren't misread.

---

## Reconciliation Queries (`sql/reconciliation.sql`)

### 1. `layer_row_counts_reconciliation`
- `bronze_stats` — counts total Bronze rows and uses the same valid-key `ROW_NUMBER()` rule as Silver to count duplicate overlap rows (`rn > 1`).
- `silver_stats`, `quarantine_stats`, `gold_stats`, `pollutant_count` — counts rows in each downstream layer.
- `CROSS JOIN` — combines those 1-row totals into a single audit row.
- Checks both `bronze_total = silver + quarantine + duplicates` and `gold_fact_rows = silver * num_pollutants`, emitting `'PASS'` or `'FAIL'`.

### 2. `per_city_reconciliation`
- Computes Bronze row count & distinct valid hours, Silver count, Quarantine count, and Gold fact count ÷ number of pollutants **per city**.
- Uses `FULL OUTER JOIN` so a city appearing in only one layer (or a `<NULL_CITY>` bucket in quarantine) is never silently hidden.
- Emits `'PASS'` only when every city's counts match across Bronze, Silver, Quarantine, and Gold.

### 3. `pollutant_mean_reconciliation`
- `UNION ALL` in `silver_means` stacks the 4 wide Silver columns into `(pollutant_code, silver_avg)`.
- `gold_means` computes `AVG(concentration_ugm3)` grouped by `pollutant_code` from `fact_air_quality`.
- Compares `ABS(silver_avg - gold_avg) < 0.0001` to prove unpivoting didn't alter or drop any numeric values.

### 4. `gold_orphan_fk_check`
- `LEFT JOIN`s `fact_air_quality` to all 4 dimension tables (`dim_date`, `dim_time`, `dim_city`, `dim_pollutant`).
- Counts rows where any dimension key comes back `NULL` (an orphan foreign key).
- Emits `'PASS'` only when all four orphan counts equal `0`.
