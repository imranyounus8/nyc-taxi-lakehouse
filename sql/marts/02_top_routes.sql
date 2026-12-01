-- Top 20 pickup -> dropoff zone pairs per month.
-- RANK leaves gaps on ties, DENSE_RANK does not; we keep both and filter on DENSE_RANK so that
-- tied routes are never arbitrarily dropped at the cut-off.
WITH route_counts AS (
    SELECT
        year, month,
        pu_zone_key, pu_zone, pu_borough,
        do_zone_key, do_zone, do_borough,
        COUNT(*)                          AS trips,
        ROUND(AVG(total_amount), 2)       AS avg_total_amount,
        ROUND(AVG(trip_duration_min), 2)  AS avg_duration_min,
        ROUND(AVG(trip_distance), 2)      AS avg_distance_mi
    FROM trips_enriched
    GROUP BY year, month, pu_zone_key, pu_zone, pu_borough, do_zone_key, do_zone, do_borough
),
ranked AS (
    SELECT
        *,
        RANK()       OVER (PARTITION BY year, month ORDER BY trips DESC) AS route_rank,
        DENSE_RANK() OVER (PARTITION BY year, month ORDER BY trips DESC) AS route_dense_rank,
        ROUND(100.0 * trips / SUM(trips) OVER (PARTITION BY year, month), 3) AS pct_of_month_trips
    FROM route_counts
)
SELECT *
FROM ranked
WHERE route_dense_rank <= 20
