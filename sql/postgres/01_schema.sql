-- Warehouse schema for the gold layer. Idempotent: safe to run on every load.
CREATE SCHEMA IF NOT EXISTS analytics;
SET search_path TO analytics;

-- ---------- dimensions ----------
CREATE TABLE IF NOT EXISTS dim_zone (
    zone_key      INTEGER PRIMARY KEY,
    borough       TEXT,
    zone          TEXT,
    service_zone  TEXT,
    is_airport    BOOLEAN NOT NULL
);

CREATE TABLE IF NOT EXISTS dim_date (
    date_key      INTEGER PRIMARY KEY,          -- yyyymmdd
    date          DATE NOT NULL UNIQUE,
    year          INTEGER NOT NULL,
    quarter       INTEGER NOT NULL,
    month         INTEGER NOT NULL,
    month_name    TEXT NOT NULL,
    day_of_month  INTEGER NOT NULL,
    day_of_week   INTEGER NOT NULL,            -- 1 = Sunday
    day_name      TEXT NOT NULL,
    week_of_year  INTEGER NOT NULL,
    is_weekend    BOOLEAN NOT NULL
);

CREATE TABLE IF NOT EXISTS dim_payment_type (
    payment_type_key  INTEGER PRIMARY KEY,
    payment_type_name TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS dim_vendor (
    vendor_key   INTEGER PRIMARY KEY,
    vendor_name  TEXT NOT NULL
);

-- ---------- fact ----------
CREATE TABLE IF NOT EXISTS fact_trips (
    trip_id               CHAR(64) PRIMARY KEY,        -- SHA-256 of the business key
    date_key              INTEGER NOT NULL REFERENCES dim_date (date_key),
    vendor_key            INTEGER,
    payment_type_key      INTEGER REFERENCES dim_payment_type (payment_type_key),
    pu_zone_key           INTEGER NOT NULL REFERENCES dim_zone (zone_key),
    do_zone_key           INTEGER NOT NULL REFERENCES dim_zone (zone_key),
    ratecode_id           INTEGER,
    pickup_ts             TIMESTAMP NOT NULL,
    dropoff_ts            TIMESTAMP NOT NULL,
    pickup_hour           INTEGER NOT NULL,
    pickup_dow            INTEGER NOT NULL,
    is_weekend            BOOLEAN NOT NULL,
    passenger_count       INTEGER,
    trip_distance         DOUBLE PRECISION,
    trip_duration_min     DOUBLE PRECISION,
    avg_speed_mph         DOUBLE PRECISION,
    fare_amount           DOUBLE PRECISION,
    extra                 DOUBLE PRECISION,
    mta_tax               DOUBLE PRECISION,
    tip_amount            DOUBLE PRECISION,
    tolls_amount          DOUBLE PRECISION,
    improvement_surcharge DOUBLE PRECISION,
    congestion_surcharge  DOUBLE PRECISION,
    airport_fee           DOUBLE PRECISION,
    total_amount          DOUBLE PRECISION,
    tip_pct               DOUBLE PRECISION,
    year                  INTEGER NOT NULL,
    month                 INTEGER NOT NULL
);

-- ---------- marts ----------
CREATE TABLE IF NOT EXISTS hourly_demand_by_borough (
    mart_row_id      BIGSERIAL PRIMARY KEY,
    borough          TEXT,
    pickup_hour      INTEGER,
    pickup_dow       INTEGER,
    dow_name         TEXT,
    grouping_level   INTEGER NOT NULL,
    trips            BIGINT NOT NULL,
    avg_fare         DOUBLE PRECISION,
    avg_duration_min DOUBLE PRECISION,
    avg_distance_mi  DOUBLE PRECISION
);
CREATE UNIQUE INDEX IF NOT EXISTS ux_hourly_demand
    ON hourly_demand_by_borough (grouping_level, borough, pickup_hour, pickup_dow) NULLS NOT DISTINCT;

CREATE TABLE IF NOT EXISTS top_routes (
    year INTEGER, month INTEGER,
    pu_zone_key INTEGER, pu_zone TEXT, pu_borough TEXT,
    do_zone_key INTEGER, do_zone TEXT, do_borough TEXT,
    trips BIGINT NOT NULL,
    avg_total_amount DOUBLE PRECISION, avg_duration_min DOUBLE PRECISION, avg_distance_mi DOUBLE PRECISION,
    route_rank INTEGER NOT NULL, route_dense_rank INTEGER NOT NULL, pct_of_month_trips DOUBLE PRECISION,
    PRIMARY KEY (year, month, pu_zone_key, do_zone_key)
);

CREATE TABLE IF NOT EXISTS daily_revenue_rolling (
    date DATE NOT NULL, date_key INTEGER PRIMARY KEY, day_name TEXT, is_weekend BOOLEAN,
    trips BIGINT NOT NULL, revenue DOUBLE PRECISION, tips DOUBLE PRECISION,
    revenue_7d_avg DOUBLE PRECISION, revenue_mtd DOUBLE PRECISION, revenue_wow_change DOUBLE PRECISION
);

CREATE TABLE IF NOT EXISTS tip_behaviour_by_payment (
    mart_row_id      BIGSERIAL PRIMARY KEY,
    payment_type     TEXT,
    borough          TEXT,
    pickup_hour      INTEGER,
    grouping_level   INTEGER NOT NULL,
    trips            BIGINT NOT NULL,
    tip_rate_pct     DOUBLE PRECISION,
    avg_tip_pct      DOUBLE PRECISION,
    pct_trips_tipped DOUBLE PRECISION
);
CREATE UNIQUE INDEX IF NOT EXISTS ux_tip_behaviour
    ON tip_behaviour_by_payment (grouping_level, payment_type, borough, pickup_hour) NULLS NOT DISTINCT;

CREATE TABLE IF NOT EXISTS airport_trips_summary (
    year INTEGER, month INTEGER, airport TEXT, direction TEXT,
    trips BIGINT NOT NULL,
    avg_fare DOUBLE PRECISION, avg_total_amount DOUBLE PRECISION, median_total_amount DOUBLE PRECISION,
    avg_duration_min DOUBLE PRECISION, avg_distance_mi DOUBLE PRECISION, avg_tip_pct DOUBLE PRECISION,
    airport_fees_collected DOUBLE PRECISION,
    PRIMARY KEY (year, month, airport, direction)
);
