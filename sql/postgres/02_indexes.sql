-- Secondary indexes on fact_trips, created after the bulk load (cheaper than maintaining them
-- row-by-row during COPY/INSERT). See docs/explain_analyze.md for before/after plans.
SET search_path TO analytics;

-- Zone + time range lookups ("JFK pickups in February", route analysis).
CREATE INDEX IF NOT EXISTS ix_fact_pu_zone_pickup ON fact_trips (pu_zone_key, pickup_ts);
-- Date-range reporting; INCLUDE makes revenue-by-day an index-only scan.
CREATE INDEX IF NOT EXISTS ix_fact_date_key ON fact_trips (date_key) INCLUDE (total_amount, tip_amount);
-- Incremental reloads delete one month at a time.
CREATE INDEX IF NOT EXISTS ix_fact_year_month ON fact_trips (year, month);

ANALYZE fact_trips;
