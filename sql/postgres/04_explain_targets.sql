-- Queries used for the EXPLAIN ANALYZE before/after-index comparison (scripts/postgres_report.py).
SET search_path TO analytics;

-- name: explain_jfk_february
-- JFK (zone 132) pickups per day in February: selective zone + time-range predicate.
SELECT date_trunc('day', pickup_ts) AS day, COUNT(*) AS trips, ROUND(AVG(total_amount)::numeric, 2) AS avg_total
FROM fact_trips
WHERE pu_zone_key = 132 AND pickup_ts >= '2023-02-01' AND pickup_ts < '2023-03-01'
GROUP BY 1 ORDER BY 1;

-- name: explain_week_revenue
-- Revenue per day for one week, range on date_key.
SELECT date_key, COUNT(*) AS trips, ROUND(SUM(total_amount)::numeric, 0) AS revenue
FROM fact_trips
WHERE date_key BETWEEN 20230213 AND 20230219
GROUP BY date_key ORDER BY date_key;
