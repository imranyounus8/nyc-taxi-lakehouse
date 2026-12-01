-- Demand by pickup borough x hour x day-of-week.
-- GROUPING SETS produce the detailed grain, a per-borough subtotal and a grand total in one pass;
-- grouping_level tells them apart (0 = detail, 3 = borough subtotal, 7 = grand total).
SELECT
    CASE WHEN GROUPING(pu_borough) = 1 THEN 'ALL' ELSE pu_borough END AS borough,
    pickup_hour,
    pickup_dow,
    CASE pickup_dow WHEN 1 THEN 'Sun' WHEN 2 THEN 'Mon' WHEN 3 THEN 'Tue' WHEN 4 THEN 'Wed'
                    WHEN 5 THEN 'Thu' WHEN 6 THEN 'Fri' WHEN 7 THEN 'Sat' END AS dow_name,
    GROUPING_ID(pu_borough, pickup_hour, pickup_dow)                   AS grouping_level,
    COUNT(*)                                                           AS trips,
    ROUND(AVG(fare_amount), 2)                                         AS avg_fare,
    ROUND(AVG(trip_duration_min), 2)                                   AS avg_duration_min,
    ROUND(AVG(trip_distance), 2)                                       AS avg_distance_mi
FROM trips_enriched
GROUP BY GROUPING SETS ((pu_borough, pickup_hour, pickup_dow), (pu_borough), ())
