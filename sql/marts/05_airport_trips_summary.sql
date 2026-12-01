-- JFK / LGA / EWR trips per month, split by direction (pickup at vs. dropoff at the airport).
WITH airports AS (
    SELECT * FROM VALUES (1, 'EWR'), (132, 'JFK'), (138, 'LGA') AS a(zone_key, airport)
),
legs AS (
    SELECT a.airport, 'pickup' AS direction, f.year, f.month, f.fare_amount, f.total_amount,
           f.trip_duration_min, f.trip_distance, f.tip_pct, f.airport_fee
    FROM fact_trips f JOIN airports a ON f.pu_zone_key = a.zone_key
    UNION ALL
    SELECT a.airport, 'dropoff' AS direction, f.year, f.month, f.fare_amount, f.total_amount,
           f.trip_duration_min, f.trip_distance, f.tip_pct, f.airport_fee
    FROM fact_trips f JOIN airports a ON f.do_zone_key = a.zone_key
)
SELECT
    year, month, airport, direction,
    COUNT(*)                                   AS trips,
    ROUND(AVG(fare_amount), 2)                 AS avg_fare,
    ROUND(AVG(total_amount), 2)                AS avg_total_amount,
    ROUND(PERCENTILE_APPROX(total_amount, 0.5), 2) AS median_total_amount,
    ROUND(AVG(trip_duration_min), 2)           AS avg_duration_min,
    ROUND(AVG(trip_distance), 2)               AS avg_distance_mi,
    ROUND(AVG(tip_pct), 2)                     AS avg_tip_pct,
    ROUND(SUM(airport_fee), 2)                 AS airport_fees_collected
FROM legs
GROUP BY year, month, airport, direction
