-- Analytical queries over the analytics schema. Each query starts with a "-- name:" marker so
-- scripts/postgres_report.py can run them one by one and capture sample output.
SET search_path TO analytics;

-- name: q01_mom_growth_by_borough
-- Month-over-month growth in trips and revenue per pickup borough (CTE + LAG).
WITH monthly AS (
    SELECT z.borough, f.year, f.month,
           COUNT(*)            AS trips,
           SUM(f.total_amount) AS revenue
    FROM fact_trips f
    JOIN dim_zone z ON z.zone_key = f.pu_zone_key
    GROUP BY z.borough, f.year, f.month
)
SELECT borough, year, month, trips,
       ROUND(revenue::numeric, 0) AS revenue,
       ROUND(100.0 * (trips - LAG(trips) OVER w) / NULLIF(LAG(trips) OVER w, 0), 2)              AS trips_mom_pct,
       ROUND((100.0 * (revenue - LAG(revenue) OVER w) / NULLIF(LAG(revenue) OVER w, 0))::numeric, 2) AS revenue_mom_pct
FROM monthly
WINDOW w AS (PARTITION BY borough ORDER BY year, month)
ORDER BY borough, year, month;

-- name: q02_fare_duration_percentiles
-- Exact percentiles of fare and duration by pickup borough (ordered-set aggregates).
SELECT z.borough,
       COUNT(*) AS trips,
       ROUND(PERCENTILE_CONT(0.5)  WITHIN GROUP (ORDER BY f.fare_amount)::numeric, 2)       AS p50_fare,
       ROUND(PERCENTILE_CONT(0.9)  WITHIN GROUP (ORDER BY f.fare_amount)::numeric, 2)       AS p90_fare,
       ROUND(PERCENTILE_CONT(0.5)  WITHIN GROUP (ORDER BY f.trip_duration_min)::numeric, 1) AS p50_duration_min,
       ROUND(PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY f.trip_duration_min)::numeric, 1) AS p95_duration_min
FROM fact_trips f
JOIN dim_zone z ON z.zone_key = f.pu_zone_key
GROUP BY z.borough
ORDER BY trips DESC;

-- name: q03_top_zones_per_borough
-- Top 3 pickup zones by revenue within each borough (ROW_NUMBER over a partition).
WITH zone_revenue AS (
    SELECT z.borough, z.zone, COUNT(*) AS trips, SUM(f.total_amount) AS revenue
    FROM fact_trips f JOIN dim_zone z ON z.zone_key = f.pu_zone_key
    GROUP BY z.borough, z.zone
), ranked AS (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY borough ORDER BY revenue DESC) AS rn
    FROM zone_revenue
)
SELECT borough, rn AS rank, zone, trips, ROUND(revenue::numeric, 0) AS revenue
FROM ranked WHERE rn <= 3
ORDER BY borough, rn;

-- name: q04_hourly_ramp_lead_lag
-- Hour-of-day demand with the change vs. previous and next hour (LAG / LEAD).
WITH hourly AS (
    SELECT pickup_hour, COUNT(*) AS trips FROM fact_trips GROUP BY pickup_hour
)
SELECT pickup_hour, trips,
       trips - LAG(trips)  OVER (ORDER BY pickup_hour) AS delta_vs_prev_hour,
       LEAD(trips) OVER (ORDER BY pickup_hour) - trips AS delta_to_next_hour,
       ROUND(100.0 * trips / SUM(trips) OVER (), 2)    AS pct_of_day
FROM hourly
ORDER BY pickup_hour;

-- name: q05_weekday_vs_weekend_cohorts
-- Weekday vs. weekend trip cohorts per month using FILTER clauses.
SELECT year, month,
       COUNT(*) FILTER (WHERE NOT is_weekend)                                           AS weekday_trips,
       COUNT(*) FILTER (WHERE is_weekend)                                               AS weekend_trips,
       ROUND(AVG(trip_distance) FILTER (WHERE NOT is_weekend)::numeric, 2)              AS weekday_avg_mi,
       ROUND(AVG(trip_distance) FILTER (WHERE is_weekend)::numeric, 2)                  AS weekend_avg_mi,
       ROUND((100 * SUM(tip_amount) FILTER (WHERE NOT is_weekend AND payment_type_key = 1)
            / NULLIF(SUM(fare_amount) FILTER (WHERE NOT is_weekend AND payment_type_key = 1), 0))::numeric, 2)
                                                                                         AS weekday_card_tip_rate,
       ROUND((100 * SUM(tip_amount) FILTER (WHERE is_weekend AND payment_type_key = 1)
            / NULLIF(SUM(fare_amount) FILTER (WHERE is_weekend AND payment_type_key = 1), 0))::numeric, 2)
                                                                                         AS weekend_card_tip_rate
FROM fact_trips
GROUP BY year, month
ORDER BY year, month;

-- name: q06_best_days_moving_avg
-- Daily revenue, 7-day moving average and the 5 best days by revenue (window frame + RANK).
WITH daily AS (
    SELECT d.date, d.day_name, SUM(f.total_amount) AS revenue
    FROM fact_trips f JOIN dim_date d ON d.date_key = f.date_key
    GROUP BY d.date, d.day_name
), scored AS (
    SELECT *,
           AVG(revenue) OVER (ORDER BY date ROWS BETWEEN 6 PRECEDING AND CURRENT ROW) AS ma7,
           RANK() OVER (ORDER BY revenue DESC) AS revenue_rank
    FROM daily
)
SELECT date, day_name, ROUND(revenue::numeric, 0) AS revenue, ROUND(ma7::numeric, 0) AS revenue_ma7,
       ROUND((100 * (revenue - ma7) / ma7)::numeric, 1) AS pct_above_ma7, revenue_rank
FROM scored
WHERE revenue_rank <= 5
ORDER BY revenue_rank;

-- name: q07_airport_vs_city
-- Airport vs. non-airport pickups: share of trips and revenue, median fare.
SELECT CASE WHEN z.is_airport THEN 'airport' ELSE 'non-airport' END AS pickup_type,
       COUNT(*) AS trips,
       ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 2)                                    AS pct_trips,
       ROUND((100.0 * SUM(f.total_amount) / SUM(SUM(f.total_amount)) OVER ())::numeric, 2)  AS pct_revenue,
       ROUND(PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY f.total_amount)::numeric, 2)       AS median_total
FROM fact_trips f JOIN dim_zone z ON z.zone_key = f.pu_zone_key
GROUP BY 1;

-- name: q08_zone_cohort_growth
-- Cohort-style comparison: bucket zones into quartiles by first-month demand (NTILE), then compare
-- how each cohort's trips changed in the following month.
WITH zone_month AS (
    SELECT pu_zone_key, year, month, COUNT(*) AS trips
    FROM fact_trips GROUP BY pu_zone_key, year, month
), first_month AS (
    SELECT MIN(year * 100 + month) AS ym FROM fact_trips
), cohorts AS (
    SELECT zm.pu_zone_key, NTILE(4) OVER (ORDER BY zm.trips DESC) AS demand_quartile
    FROM zone_month zm, first_month fm
    WHERE zm.year * 100 + zm.month = fm.ym
)
SELECT c.demand_quartile,
       COUNT(DISTINCT c.pu_zone_key) AS zones,
       SUM(zm.trips) FILTER (WHERE zm.year * 100 + zm.month = fm.ym)  AS trips_first_month,
       SUM(zm.trips) FILTER (WHERE zm.year * 100 + zm.month > fm.ym)  AS trips_later_months,
       ROUND(100.0 * (SUM(zm.trips) FILTER (WHERE zm.year * 100 + zm.month > fm.ym)
             - SUM(zm.trips) FILTER (WHERE zm.year * 100 + zm.month = fm.ym))
             / SUM(zm.trips) FILTER (WHERE zm.year * 100 + zm.month = fm.ym), 2) AS pct_change
FROM cohorts c
JOIN zone_month zm ON zm.pu_zone_key = c.pu_zone_key
CROSS JOIN first_month fm
GROUP BY c.demand_quartile
ORDER BY c.demand_quartile;

-- name: q09_pareto_zones
-- Pareto: how many pickup zones account for 50 / 80 / 95 % of trips (running SUM window).
WITH zone_trips AS (
    SELECT pu_zone_key, COUNT(*) AS trips FROM fact_trips GROUP BY pu_zone_key
), cumulative AS (
    SELECT pu_zone_key, trips,
           ROW_NUMBER() OVER (ORDER BY trips DESC) AS zone_rank,
           SUM(trips) OVER (ORDER BY trips DESC ROWS UNBOUNDED PRECEDING) * 1.0 / SUM(trips) OVER () AS cum_share
    FROM zone_trips
)
SELECT t.threshold, MIN(zone_rank) AS zones_needed, (SELECT COUNT(*) FROM zone_trips) AS zones_with_pickups
FROM cumulative c
CROSS JOIN (VALUES (0.5), (0.8), (0.95)) AS t(threshold)
WHERE c.cum_share >= t.threshold
GROUP BY t.threshold
ORDER BY t.threshold;

-- name: q10_payment_mix_shift
-- Payment-type share per month and its change in percentage points vs. the previous month.
WITH mix AS (
    SELECT f.year, f.month, p.payment_type_name, COUNT(*) AS trips,
           100.0 * COUNT(*) / SUM(COUNT(*)) OVER (PARTITION BY f.year, f.month) AS share_pct
    FROM fact_trips f JOIN dim_payment_type p ON p.payment_type_key = f.payment_type_key
    GROUP BY f.year, f.month, p.payment_type_name
)
SELECT year, month, payment_type_name, trips, ROUND(share_pct, 2) AS share_pct,
       ROUND(share_pct - LAG(share_pct) OVER (PARTITION BY payment_type_name ORDER BY year, month), 2) AS share_change_pp
FROM mix
ORDER BY year, month, trips DESC;
