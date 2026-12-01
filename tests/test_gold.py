from datetime import date, datetime
from pathlib import Path

from chispa import assert_df_equality
from pyspark.sql import Row

from taxi_lakehouse.gold.dimensions import build_dim_date
from taxi_lakehouse.gold.facts import build_fact, trip_id
from taxi_lakehouse.gold.marts import enrich_trips

SQL = Path(__file__).resolve().parents[1] / "sql" / "marts"


def test_trip_id_is_deterministic_and_null_safe(spark):
    df = spark.createDataFrame([(1, None), (1, None), (2, None)], "VendorID int, total_amount double")
    ids = [r.id for r in df.select(trip_id(["VendorID", "total_amount"]).alias("id")).collect()]
    assert ids[0] == ids[1] != ids[2] and len(ids[0]) == 64


def test_dim_date_covers_year(spark):
    dim = build_dim_date(spark, 2023)
    assert dim.count() == 365
    first = dim.orderBy("date_key").first()
    assert (first.date_key, first.day_name, first.is_weekend) == (20230101, "Sunday", True)


def fact_rows(spark, trips):
    """trips: (pu, do, pickup datetime, total_amount)."""
    rows = []
    for i, (pu, do, ts, total) in enumerate(trips):
        rows.append(
            Row(
                VendorID=1,
                tpep_pickup_datetime=ts,
                tpep_dropoff_datetime=ts.replace(minute=30),
                PULocationID=pu,
                DOLocationID=do,
                RatecodeID=1,
                payment_type=1,
                passenger_count=1,
                trip_distance=float(i + 1),
                trip_duration_min=30.0,
                avg_speed_mph=2.0,
                fare_amount=total,
                extra=0.0,
                mta_tax=0.0,
                tip_amount=0.0,
                tolls_amount=0.0,
                improvement_surcharge=0.0,
                congestion_surcharge=0.0,
                airport_fee=0.0,
                total_amount=total,
                tip_pct=0.0,
                pickup_hour=ts.hour,
                pickup_dow=1,
                is_weekend=False,
                year=ts.year,
                month=ts.month,
            )
        )
    return build_fact(spark.createDataFrame(rows))


def register(spark, fact):
    zones = spark.createDataFrame(
        [
            (1, "EWR", "Newark Airport", "EWR"),
            (132, "Queens", "JFK Airport", "Airports"),
            (236, "Manhattan", "Upper East Side North", "Yellow Zone"),
        ],
        "zone_key int, borough string, zone string, service_zone string",
    )
    fact.createOrReplaceTempView("fact_trips")
    build_dim_date(spark, 2023).createOrReplaceTempView("dim_date")
    enrich_trips(fact, zones).createOrReplaceTempView("trips_enriched")


def test_top_routes_dense_rank(spark):
    t = datetime(2023, 1, 2, 8, 0)
    fact = fact_rows(spark, [(132, 236, t, 10.0)] * 3 + [(236, 132, t, 20.0)] * 3 + [(1, 236, t, 30.0)])
    register(spark, fact)
    out = (
        spark.sql((SQL / "02_top_routes.sql").read_text())
        .select("pu_zone", "do_zone", "trips", "route_rank", "route_dense_rank")
        .orderBy("route_dense_rank", "pu_zone")
    )
    expected = spark.createDataFrame(
        [
            ("JFK Airport", "Upper East Side North", 3, 1, 1),
            ("Upper East Side North", "JFK Airport", 3, 1, 1),
            ("Newark Airport", "Upper East Side North", 1, 3, 2),
        ],
        "pu_zone string, do_zone string, trips bigint, route_rank int, route_dense_rank int",
    )
    assert_df_equality(out, expected, ignore_nullable=True)


def test_daily_revenue_rolling_window(spark):
    days = [datetime(2023, 1, d, 12, 0) for d in range(1, 10) if d != 5]  # 5 Jan has no trips
    fact = fact_rows(spark, [(132, 236, ts, float(ts.day * 10)) for ts in days])
    register(spark, fact)
    out = spark.sql((SQL / "03_daily_revenue_rolling.sql").read_text()).orderBy("date")
    rows = out.collect()
    assert [r.date for r in rows] == [date(2023, 1, d) for d in range(1, 10)]  # gap day kept via dim_date
    jan5 = rows[4]
    assert (jan5.trips, jan5.revenue) == (0, 0.0)
    # 7-day window ending 7 Jan: (10+20+30+40+0+60+70)/7
    assert rows[6].revenue_7d_avg == round(230 / 7, 2)
    # 8 Jan vs 1 Jan
    assert rows[7].revenue_wow_change == 80.0 - 10.0
    assert rows[8].revenue_mtd == 10 + 20 + 30 + 40 + 60 + 70 + 80 + 90


def test_hourly_demand_grouping_sets(spark):
    t = datetime(2023, 1, 2, 8, 0)
    fact = fact_rows(spark, [(132, 236, t, 10.0), (132, 236, t.replace(hour=9), 20.0), (236, 1, t, 30.0)])
    register(spark, fact)
    out = spark.sql((SQL / "01_hourly_demand_by_borough.sql").read_text())
    totals = {(r.borough, r.grouping_level): r.trips for r in out.where("grouping_level > 0").collect()}
    assert totals == {("Queens", 3): 2, ("Manhattan", 3): 1, ("ALL", 7): 3}
