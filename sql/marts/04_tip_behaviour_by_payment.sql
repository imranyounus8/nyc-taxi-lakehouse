-- Tip behaviour by payment type, pickup borough and hour, with ROLLUP subtotals.
-- Note: the TLC only records card tips; cash tips are always 0, which the mart makes visible.
SELECT
    CASE WHEN GROUPING(p.payment_type_name) = 1 THEN 'ALL' ELSE p.payment_type_name END AS payment_type,
    CASE WHEN GROUPING(e.pu_borough) = 1        THEN 'ALL' ELSE e.pu_borough END        AS borough,
    e.pickup_hour,
    GROUPING_ID(p.payment_type_name, e.pu_borough, e.pickup_hour)                       AS grouping_level,
    COUNT(*)                                                                            AS trips,
    ROUND(100.0 * SUM(e.tip_amount) / NULLIF(SUM(e.fare_amount), 0), 2)                 AS tip_rate_pct,
    ROUND(AVG(e.tip_pct), 2)                                                            AS avg_tip_pct,
    ROUND(100.0 * AVG(CASE WHEN e.tip_amount > 0 THEN 1 ELSE 0 END), 2)                 AS pct_trips_tipped
FROM trips_enriched e
JOIN dim_payment_type p ON e.payment_type_key = p.payment_type_key
GROUP BY ROLLUP (p.payment_type_name, e.pu_borough, e.pickup_hour)
