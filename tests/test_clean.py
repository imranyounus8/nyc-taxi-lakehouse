from datetime import datetime

from chispa import assert_df_equality
from pyspark.sql import Row

from taxi_lakehouse.silver.clean import add_derived_columns, deduplicate

KEY = dict(
    VendorID=1,
    tpep_pickup_datetime=datetime(2023, 1, 7, 9, 0),
    tpep_dropoff_datetime=datetime(2023, 1, 7, 9, 30),
    PULocationID=132,
    DOLocationID=236,
    total_amount=50.0,
)


def test_deduplicate_on_composite_key(spark):
    rows = [
        Row(**KEY, tip_amount=1.0),
        Row(**KEY, tip_amount=2.0),
        Row(**{**KEY, "total_amount": 51.0}, tip_amount=1.0),
    ]
    out = deduplicate(spark.createDataFrame(rows))
    assert out.count() == 2
    assert sorted(r.total_amount for r in out.collect()) == [50.0, 51.0]


def test_derived_columns(spark):
    df = spark.createDataFrame(
        [
            Row(
                tpep_pickup_datetime=datetime(2023, 1, 7, 9, 0),
                tpep_dropoff_datetime=datetime(2023, 1, 7, 9, 30),
                trip_distance=10.0,
                fare_amount=40.0,
                tip_amount=8.0,
                passenger_count=None,
            ),
            Row(
                tpep_pickup_datetime=datetime(2023, 1, 9, 17, 0),
                tpep_dropoff_datetime=datetime(2023, 1, 9, 17, 6),
                trip_distance=1.0,
                fare_amount=0.0,
                tip_amount=0.0,
                passenger_count=2,
            ),
        ],
        "tpep_pickup_datetime timestamp, tpep_dropoff_datetime timestamp, trip_distance double, "
        "fare_amount double, tip_amount double, passenger_count int",
    )
    out = add_derived_columns(df).select(
        "trip_duration_min",
        "avg_speed_mph",
        "pickup_hour",
        "pickup_dow",
        "is_weekend",
        "tip_pct",
        "passenger_count_missing",
    )
    expected = spark.createDataFrame(
        [(30.0, 20.0, 9, 7, True, 20.0, True), (6.0, 10.0, 17, 2, False, None, False)],
        "trip_duration_min double, avg_speed_mph double, pickup_hour int, pickup_dow int, is_weekend boolean, "
        "tip_pct double, passenger_count_missing boolean",
    )
    assert_df_equality(out, expected, ignore_nullable=True)
