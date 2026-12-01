-- Daily revenue with a 7-day rolling average, month-to-date running total and week-over-week change.
-- Driven from dim_date (LEFT JOIN) so a day with no trips would still appear with zero revenue.
WITH bounds AS (
    SELECT MIN(date_key) AS min_key, MAX(date_key) AS max_key FROM fact_trips
),
daily AS (
    SELECT
        d.date, d.date_key, d.day_name, d.is_weekend,
        COUNT(f.trip_id)                         AS trips,
        ROUND(COALESCE(SUM(f.total_amount), 0), 2) AS revenue,
        ROUND(COALESCE(SUM(f.tip_amount), 0), 2)   AS tips
    FROM dim_date d
    CROSS JOIN bounds b
    LEFT JOIN fact_trips f ON f.date_key = d.date_key
    WHERE d.date_key BETWEEN b.min_key AND b.max_key
    GROUP BY d.date, d.date_key, d.day_name, d.is_weekend
)
SELECT
    *,
    ROUND(AVG(revenue) OVER (ORDER BY date ROWS BETWEEN 6 PRECEDING AND CURRENT ROW), 2) AS revenue_7d_avg,
    ROUND(SUM(revenue) OVER (PARTITION BY year(date), month(date) ORDER BY date
                             ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), 2)        AS revenue_mtd,
    ROUND(revenue - LAG(revenue, 7) OVER (ORDER BY date), 2)                              AS revenue_wow_change
FROM daily
