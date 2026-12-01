import json
from datetime import datetime, timedelta

import pytest
from pyspark.sql import Row

from taxi_lakehouse.silver import quality

T0 = datetime(2023, 1, 15, 10, 0)


def make_trip(**overrides):
    base = dict(
        tpep_pickup_datetime=T0,
        tpep_dropoff_datetime=T0 + timedelta(minutes=15),
        trip_distance=3.0,
        fare_amount=15.0,
        total_amount=20.0,
        passenger_count=1,
        PULocationID=132,
        DOLocationID=236,
    )
    base.update(overrides)
    return base


SCHEMA = (
    "tpep_pickup_datetime timestamp, tpep_dropoff_datetime timestamp, trip_distance double, "
    "fare_amount double, total_amount double, passenger_count int, PULocationID int, DOLocationID int"
)


def passes(spark, column, **overrides) -> bool | None:
    df = spark.createDataFrame([Row(**make_trip(**overrides))], SCHEMA)
    return df.select(column.alias("ok")).first().ok


@pytest.mark.parametrize(
    ("overrides", "expected"),
    [({}, True), ({"tpep_pickup_datetime": None}, False), ({"tpep_dropoff_datetime": None}, False)],
)
def test_timestamps_not_null(spark, overrides, expected):
    assert bool(passes(spark, quality.timestamps_not_null(), **overrides)) is expected


def test_dropoff_after_pickup(spark):
    assert passes(spark, quality.dropoff_after_pickup())
    assert not passes(spark, quality.dropoff_after_pickup(), tpep_dropoff_datetime=T0)
    assert not passes(spark, quality.dropoff_after_pickup(), tpep_dropoff_datetime=T0 - timedelta(minutes=1))


def test_pickup_in_file_month(spark):
    assert passes(spark, quality.pickup_in_file_month(2023, 1))
    assert not passes(spark, quality.pickup_in_file_month(2023, 2))
    assert not passes(spark, quality.pickup_in_file_month(2023, 1), tpep_pickup_datetime=datetime(2022, 12, 31))


@pytest.mark.parametrize(("minutes", "expected"), [(0.5, False), (1, True), (360, True), (361, False)])
def test_duration_in_range(spark, minutes, expected):
    drop = T0 + timedelta(minutes=minutes)
    assert passes(spark, quality.duration_in_range(1, 360), tpep_dropoff_datetime=drop) is expected


@pytest.mark.parametrize(("miles", "expected"), [(0.0, False), (0.1, True), (199.9, True), (200.0, False)])
def test_distance_in_range(spark, miles, expected):
    assert passes(spark, quality.distance_in_range(200), trip_distance=miles) is expected


@pytest.mark.parametrize(("fare", "total", "expected"), [(0.0, 0.0, True), (-1.0, 5.0, False), (5.0, -0.5, False)])
def test_amounts_non_negative(spark, fare, total, expected):
    assert passes(spark, quality.amounts_non_negative(), fare_amount=fare, total_amount=total) is expected


@pytest.mark.parametrize(("count", "expected"), [(None, True), (0, False), (1, True), (8, True), (9, False)])
def test_passenger_count_in_range_allows_null(spark, count, expected):
    assert passes(spark, quality.passenger_count_in_range(1, 8), passenger_count=count) is expected


def test_locations_in_zone_lookup(spark):
    rule = quality.locations_in_zone_lookup([132, 236])
    assert passes(spark, rule)
    assert not passes(spark, rule, DOLocationID=999)
    assert not passes(spark, rule, PULocationID=None)


def test_apply_rules_collects_every_failure(spark, base_config):
    rules = quality.build_rules(base_config.quality, 2023, 1, [132, 236])
    df = spark.createDataFrame(
        [Row(**make_trip()), Row(**make_trip(trip_distance=0.0, fare_amount=-3.0, passenger_count=None))], SCHEMA
    )
    reasons = [r.rejection_reason for r in quality.apply_rules(df, rules).collect()]
    assert reasons == [[], ["distance_0_to_200mi", "amounts_non_negative"]]
    stats = quality.summarize(quality.apply_rules(df, rules), rules)
    assert (stats["rows_in"], stats["rows_valid"], stats["rows_rejected"]) == (2, 1, 1)
    assert stats["passenger_count_null"] == 1 and stats["failed_amounts_non_negative"] == 1


def test_gate_fails_above_threshold(base_config, tmp_path):
    import dataclasses

    cfg = dataclasses.replace(base_config, lakehouse_dir=tmp_path)
    cfg.reports_dir.mkdir()
    for month, rate in ((1, 0.01), (2, 0.09)):
        with open(quality.report_path(cfg, 2023, month), "w") as fh:
            json.dump({"rejection_rate": rate}, fh)
    assert quality.check_gate(cfg, [(2023, 1)]) == {"2023-01": 0.01}
    with pytest.raises(ValueError, match="2023-02"):
        quality.check_gate(cfg, [(2023, 1), (2023, 2)])
