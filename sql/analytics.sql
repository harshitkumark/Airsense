-- AirSense Spark SQL Analytics Queries (Prompt 4)
-- Temp views expected:
--   fact_air_quality, dim_date, dim_time, dim_city, dim_pollutant

-- @name: daily_average_per_city
-- 1. Daily average PM2.5 per city with CPCB India 24-hour category label.
WITH daily_pm25 AS (
    SELECT
        d.full_date,
        c.city_name,
        p.pollutant_code,
        COUNT(*) AS hourly_readings,
        ROUND(AVG(f.concentration_ugm3), 2) AS avg_pm25_ugm3,
        ROUND(MIN(f.concentration_ugm3), 2) AS min_pm25_ugm3,
        ROUND(MAX(f.concentration_ugm3), 2) AS max_pm25_ugm3
    FROM fact_air_quality f
    INNER JOIN dim_date d ON f.date_key = d.date_key
    INNER JOIN dim_city c ON f.city_key = c.city_key
    INNER JOIN dim_pollutant p ON f.pollutant_key = p.pollutant_key
    WHERE p.pollutant_code = 'pm2_5'
    GROUP BY d.full_date, c.city_name, p.pollutant_code
)
SELECT
    full_date,
    city_name,
    hourly_readings,
    avg_pm25_ugm3,
    min_pm25_ugm3,
    max_pm25_ugm3,
    CASE
        WHEN avg_pm25_ugm3 <= 30 THEN 'Good'
        WHEN avg_pm25_ugm3 <= 60 THEN 'Satisfactory'
        WHEN avg_pm25_ugm3 <= 90 THEN 'Moderate'
        WHEN avg_pm25_ugm3 <= 120 THEN 'Poor'
        WHEN avg_pm25_ugm3 <= 250 THEN 'Very Poor'
        ELSE 'Severe'
    END AS cpcb_pm25_category
FROM daily_pm25
ORDER BY full_date DESC, avg_pm25_ugm3 DESC;

-- @name: rolling_7d_pm25
-- 2. 7-day rolling average PM2.5 per city using a sliding row window.
WITH daily_pm25 AS (
    SELECT
        d.full_date,
        c.city_name,
        COUNT(*) AS hourly_readings,
        AVG(f.concentration_ugm3) AS daily_avg_pm25
    FROM fact_air_quality f
    INNER JOIN dim_date d ON f.date_key = d.date_key
    INNER JOIN dim_city c ON f.city_key = c.city_key
    INNER JOIN dim_pollutant p ON f.pollutant_key = p.pollutant_key
    WHERE p.pollutant_code = 'pm2_5'
    GROUP BY d.full_date, c.city_name
),
rolling_calc AS (
    SELECT
        full_date,
        city_name,
        hourly_readings,
        ROUND(daily_avg_pm25, 2) AS daily_avg_pm25,
        ROUND(
            AVG(daily_avg_pm25) OVER (
                PARTITION BY city_name
                ORDER BY full_date
                ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
            ),
            2
        ) AS rolling_7d_pm25,
        COUNT(*) OVER (
            PARTITION BY city_name
            ORDER BY full_date
            ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
        ) AS days_in_window
    FROM daily_pm25
)
SELECT
    full_date,
    city_name,
    hourly_readings,
    daily_avg_pm25,
    rolling_7d_pm25,
    days_in_window,
    CASE
        WHEN days_in_window = 7 THEN 'Full 7-day window'
        ELSE 'Warm-up (<7 days)'
    END AS window_status
FROM rolling_calc
ORDER BY full_date DESC, rolling_7d_pm25 DESC;

-- @name: city_ranking
-- 3. Overall PM2.5 city ranking with current SCD Type 2 monitoring priority.
WITH current_city AS (
    SELECT
        city_name,
        monitoring_priority
    FROM dim_city
    WHERE is_current = TRUE
),
city_daily AS (
    SELECT
        c.city_name,
        d.full_date,
        AVG(f.concentration_ugm3) AS daily_avg_pm25
    FROM fact_air_quality f
    INNER JOIN dim_city c ON f.city_key = c.city_key
    INNER JOIN dim_date d ON f.date_key = d.date_key
    INNER JOIN dim_pollutant p ON f.pollutant_key = p.pollutant_key
    WHERE p.pollutant_code = 'pm2_5'
    GROUP BY c.city_name, d.full_date
),
city_summary AS (
    SELECT
        cd.city_name,
        COUNT(*) AS days_observed,
        ROUND(AVG(cd.daily_avg_pm25), 2) AS overall_avg_pm25,
        ROUND(MAX(cd.daily_avg_pm25), 2) AS peak_daily_pm25,
        SUM(CASE WHEN cd.daily_avg_pm25 > 60 THEN 1 ELSE 0 END) AS days_above_60_ugm3
    FROM city_daily cd
    GROUP BY cd.city_name
)
SELECT
    RANK() OVER (ORDER BY cs.overall_avg_pm25 DESC) AS pm25_rank,
    DENSE_RANK() OVER (ORDER BY cs.overall_avg_pm25 DESC) AS pm25_dense_rank,
    cs.city_name,
    cc.monitoring_priority,
    cs.overall_avg_pm25,
    cs.peak_daily_pm25,
    cs.days_observed,
    cs.days_above_60_ugm3,
    ROUND(100.0 * cs.days_above_60_ugm3 / cs.days_observed, 1) AS pct_days_above_60,
    CASE
        WHEN cs.overall_avg_pm25 <= 30 THEN 'Good'
        WHEN cs.overall_avg_pm25 <= 60 THEN 'Satisfactory'
        WHEN cs.overall_avg_pm25 <= 90 THEN 'Moderate'
        WHEN cs.overall_avg_pm25 <= 120 THEN 'Poor'
        WHEN cs.overall_avg_pm25 <= 250 THEN 'Very Poor'
        ELSE 'Severe'
    END AS avg_cpcb_category
FROM city_summary cs
INNER JOIN current_city cc ON cs.city_name = cc.city_name
ORDER BY pm25_rank, cs.city_name;

-- @name: worst_hours_of_day
-- 4. Top 3 worst hours of the day (IST) for PM2.5 in each city.
WITH hourly_avg AS (
    SELECT
        c.city_name,
        t.hour_of_day,
        t.hour_label,
        t.time_of_day,
        COUNT(*) AS obs_count,
        ROUND(AVG(f.concentration_ugm3), 2) AS avg_pm25_ugm3
    FROM fact_air_quality f
    INNER JOIN dim_city c ON f.city_key = c.city_key
    INNER JOIN dim_time t ON f.time_key = t.time_key
    INNER JOIN dim_pollutant p ON f.pollutant_key = p.pollutant_key
    WHERE p.pollutant_code = 'pm2_5'
    GROUP BY c.city_name, t.hour_of_day, t.hour_label, t.time_of_day
),
ranked_hours AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY city_name
            ORDER BY avg_pm25_ugm3 DESC, hour_of_day ASC
        ) AS hour_rank_in_city
    FROM hourly_avg
)
SELECT
    city_name,
    hour_rank_in_city,
    hour_label,
    time_of_day,
    avg_pm25_ugm3,
    obs_count,
    CASE
        WHEN hour_rank_in_city = 1 THEN 'Peak worst hour'
        ELSE 'Top-3 elevated hour'
    END AS hour_flag
FROM ranked_hours
WHERE hour_rank_in_city <= 3
ORDER BY city_name, hour_rank_in_city;

-- @name: week_over_week_change
-- 5. Week-over-week average PM2.5 change per city (ISO week starting Monday).
WITH weekly_pm25 AS (
    SELECT
        CAST(DATE_TRUNC('week', d.full_date) AS DATE) AS week_start,
        c.city_name,
        COUNT(DISTINCT d.full_date) AS days_in_week,
        AVG(f.concentration_ugm3) AS avg_pm25_ugm3
    FROM fact_air_quality f
    INNER JOIN dim_date d ON f.date_key = d.date_key
    INNER JOIN dim_city c ON f.city_key = c.city_key
    INNER JOIN dim_pollutant p ON f.pollutant_key = p.pollutant_key
    WHERE p.pollutant_code = 'pm2_5'
    GROUP BY CAST(DATE_TRUNC('week', d.full_date) AS DATE), c.city_name
),
wow_calc AS (
    SELECT
        week_start,
        city_name,
        days_in_week,
        ROUND(avg_pm25_ugm3, 2) AS avg_pm25_ugm3,
        ROUND(
            LAG(avg_pm25_ugm3) OVER (PARTITION BY city_name ORDER BY week_start),
            2
        ) AS prev_week_pm25
    FROM weekly_pm25
)
SELECT
    week_start,
    city_name,
    days_in_week,
    avg_pm25_ugm3,
    prev_week_pm25,
    ROUND(avg_pm25_ugm3 - prev_week_pm25, 2) AS wow_diff_ugm3,
    CASE
        WHEN prev_week_pm25 IS NULL OR prev_week_pm25 = 0 THEN NULL
        ELSE ROUND(100.0 * (avg_pm25_ugm3 - prev_week_pm25) / prev_week_pm25, 1)
    END AS wow_pct_change,
    CASE
        WHEN prev_week_pm25 IS NULL THEN 'Baseline (no prior week)'
        WHEN avg_pm25_ugm3 > prev_week_pm25 THEN 'Worsened'
        WHEN avg_pm25_ugm3 < prev_week_pm25 THEN 'Improved'
        ELSE 'Flat'
    END AS trend,
    CASE
        WHEN days_in_week < 7 THEN 'Partial week'
        ELSE 'Full week'
    END AS week_completeness
FROM wow_calc
ORDER BY week_start DESC, city_name;
