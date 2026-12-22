-- AirSense Layer Reconciliation Queries (Prompt 4)
-- Temp views expected:
--   bronze_air_quality, silver_air_quality, silver_quarantine,
--   fact_air_quality, dim_date, dim_time, dim_city, dim_pollutant

-- @name: layer_row_counts_reconciliation
-- Reconciles total row counts across Bronze, Silver, Quarantine, and Gold.
WITH bronze_stats AS (
    SELECT
        COUNT(*) AS bronze_total_rows,
        SUM(CASE WHEN rn > 1 THEN 1 ELSE 0 END) AS bronze_duplicate_rows
    FROM (
        SELECT
            CASE
                WHEN NULLIF(TRIM(city), '') IS NOT NULL
                     AND TRY_TO_TIMESTAMP(TRIM(time), 'yyyy-MM-dd''T''HH:mm') IS NOT NULL
                THEN ROW_NUMBER() OVER (
                    PARTITION BY TRIM(city), TRY_TO_TIMESTAMP(TRIM(time), 'yyyy-MM-dd''T''HH:mm')
                    ORDER BY ingestion_time DESC NULLS LAST
                )
                ELSE 1
            END AS rn
        FROM bronze_air_quality
    ) ranked_bronze
),
silver_stats AS (
    SELECT COUNT(*) AS silver_rows FROM silver_air_quality
),
quarantine_stats AS (
    SELECT COUNT(*) AS quarantine_rows FROM silver_quarantine
),
gold_stats AS (
    SELECT COUNT(*) AS gold_fact_rows FROM fact_air_quality
),
pollutant_count AS (
    SELECT COUNT(*) AS num_pollutants FROM dim_pollutant
)
SELECT
    b.bronze_total_rows,
    b.bronze_duplicate_rows,
    s.silver_rows,
    q.quarantine_rows,
    b.bronze_total_rows - (s.silver_rows + q.quarantine_rows + b.bronze_duplicate_rows) AS bronze_to_silver_diff,
    g.gold_fact_rows,
    s.silver_rows * p.num_pollutants AS expected_gold_fact_rows,
    g.gold_fact_rows - (s.silver_rows * p.num_pollutants) AS silver_to_gold_diff,
    CASE
        WHEN b.bronze_total_rows = s.silver_rows + q.quarantine_rows + b.bronze_duplicate_rows
             AND g.gold_fact_rows = s.silver_rows * p.num_pollutants
        THEN 'PASS'
        ELSE 'FAIL'
    END AS status
FROM bronze_stats b
CROSS JOIN silver_stats s
CROSS JOIN quarantine_stats q
CROSS JOIN gold_stats g
CROSS JOIN pollutant_count p;

-- @name: per_city_reconciliation
-- Reconciles distinct valid-key Bronze rows, Silver, Quarantine, and Gold per city.
WITH bronze_city AS (
    SELECT
        COALESCE(NULLIF(TRIM(city), ''), '<NULL_CITY>') AS city_name,
        COUNT(*) AS bronze_rows,
        COUNT(DISTINCT CASE
            WHEN TRY_TO_TIMESTAMP(TRIM(time), 'yyyy-MM-dd''T''HH:mm') IS NOT NULL
            THEN TRY_TO_TIMESTAMP(TRIM(time), 'yyyy-MM-dd''T''HH:mm')
        END) AS bronze_distinct_hours
    FROM bronze_air_quality
    GROUP BY COALESCE(NULLIF(TRIM(city), ''), '<NULL_CITY>')
),
silver_city AS (
    SELECT
        city AS city_name,
        COUNT(*) AS silver_rows
    FROM silver_air_quality
    GROUP BY city
),
quarantine_city AS (
    SELECT
        COALESCE(city, '<NULL_CITY>') AS city_name,
        COUNT(*) AS quarantine_rows
    FROM silver_quarantine
    GROUP BY COALESCE(city, '<NULL_CITY>')
),
gold_city AS (
    SELECT
        c.city_name,
        COUNT(*) AS gold_fact_rows,
        COUNT(*) / (SELECT COUNT(*) FROM dim_pollutant) AS gold_city_hours
    FROM fact_air_quality f
    INNER JOIN dim_city c ON f.city_key = c.city_key
    GROUP BY c.city_name
)
SELECT
    COALESCE(b.city_name, s.city_name, q.city_name, g.city_name) AS city_name,
    COALESCE(b.bronze_rows, 0) AS bronze_rows,
    COALESCE(b.bronze_distinct_hours, 0) AS bronze_distinct_hours,
    COALESCE(s.silver_rows, 0) AS silver_rows,
    COALESCE(q.quarantine_rows, 0) AS quarantine_rows,
    COALESCE(g.gold_fact_rows, 0) AS gold_fact_rows,
    COALESCE(g.gold_city_hours, 0) AS gold_city_hours,
    CASE
        WHEN COALESCE(s.silver_rows, 0) = COALESCE(g.gold_city_hours, 0)
             AND COALESCE(b.bronze_distinct_hours, 0) = COALESCE(s.silver_rows, 0) + COALESCE(q.quarantine_rows, 0)
        THEN 'PASS'
        ELSE 'FAIL'
    END AS status
FROM bronze_city b
FULL OUTER JOIN silver_city s ON b.city_name = s.city_name
FULL OUTER JOIN quarantine_city q ON COALESCE(b.city_name, s.city_name) = q.city_name
FULL OUTER JOIN gold_city g ON COALESCE(b.city_name, s.city_name, q.city_name) = g.city_name
ORDER BY city_name;

-- @name: pollutant_mean_reconciliation
-- Proves unpivoting Silver -> Gold preserved every pollutant's mean exactly.
WITH silver_means AS (
    SELECT 'pm2_5' AS pollutant_code, AVG(pm2_5_ugm3) AS silver_avg FROM silver_air_quality
    UNION ALL
    SELECT 'pm10'  AS pollutant_code, AVG(pm10_ugm3)  AS silver_avg FROM silver_air_quality
    UNION ALL
    SELECT 'no2'   AS pollutant_code, AVG(no2_ugm3)   AS silver_avg FROM silver_air_quality
    UNION ALL
    SELECT 'o3'    AS pollutant_code, AVG(o3_ugm3)    AS silver_avg FROM silver_air_quality
),
gold_means AS (
    SELECT
        p.pollutant_code,
        AVG(f.concentration_ugm3) AS gold_avg
    FROM fact_air_quality f
    INNER JOIN dim_pollutant p ON f.pollutant_key = p.pollutant_key
    GROUP BY p.pollutant_code
)
SELECT
    s.pollutant_code,
    ROUND(s.silver_avg, 4) AS silver_avg,
    ROUND(g.gold_avg, 4) AS gold_avg,
    ROUND(ABS(s.silver_avg - g.gold_avg), 8) AS abs_diff,
    CASE
        WHEN ABS(s.silver_avg - g.gold_avg) < 0.0001 THEN 'PASS'
        ELSE 'FAIL'
    END AS status
FROM silver_means s
INNER JOIN gold_means g ON s.pollutant_code = g.pollutant_code
ORDER BY s.pollutant_code;

-- @name: gold_orphan_fk_check
-- Checks that every foreign key in fact_air_quality exists in its dimension.
SELECT
    SUM(CASE WHEN d.date_key IS NULL THEN 1 ELSE 0 END) AS orphan_date_keys,
    SUM(CASE WHEN t.time_key IS NULL THEN 1 ELSE 0 END) AS orphan_time_keys,
    SUM(CASE WHEN c.city_key IS NULL THEN 1 ELSE 0 END) AS orphan_city_keys,
    SUM(CASE WHEN p.pollutant_key IS NULL THEN 1 ELSE 0 END) AS orphan_pollutant_keys,
    CASE
        WHEN SUM(CASE WHEN d.date_key IS NULL THEN 1 ELSE 0 END) = 0
             AND SUM(CASE WHEN t.time_key IS NULL THEN 1 ELSE 0 END) = 0
             AND SUM(CASE WHEN c.city_key IS NULL THEN 1 ELSE 0 END) = 0
             AND SUM(CASE WHEN p.pollutant_key IS NULL THEN 1 ELSE 0 END) = 0
        THEN 'PASS'
        ELSE 'FAIL'
    END AS status
FROM fact_air_quality f
LEFT JOIN dim_date d ON f.date_key = d.date_key
LEFT JOIN dim_time t ON f.time_key = t.time_key
LEFT JOIN dim_city c ON f.city_key = c.city_key
LEFT JOIN dim_pollutant p ON f.pollutant_key = p.pollutant_key;
