"""End-to-end: run bronze -> silver -> dq_check -> gold on a 10k-row sample of January 2023."""

import pytest
from pyspark.sql import functions as F

from taxi_lakehouse.jobs.run_pipeline import run_pipeline

pytestmark = pytest.mark.integration
MONTHS = [(2023, 1)]


def read(spark, cfg, layer, name):
    return spark.read.format("delta").load(cfg.table(layer, name))


def test_full_pipeline_on_sample(spark, base_config):
    cfg = base_config
    results = run_pipeline(cfg, ["bronze", "silver", "dq_check", "gold"], MONTHS, spark=spark)

    bronze = read(spark, cfg, "bronze", "trips").count()
    silver = read(spark, cfg, "silver", "trips").count()
    rejected = read(spark, cfg, "silver", "trips_rejected").count()
    fact = read(spark, cfg, "gold", "fact_trips").count()
    dq = results["silver"]["2023-01"]

    assert bronze == 10_000
    assert dq["rows_in"] == bronze
    assert silver + rejected + dq["duplicates_removed"] == bronze
    assert fact == silver
    assert results["dq_check"]["2023-01"] <= cfg.quality.max_rejection_rate
    # rejected rows always carry at least one reason; valid rows satisfy the month rule
    assert read(spark, cfg, "silver", "trips_rejected").where(F.size("rejection_reason") == 0).count() == 0
    assert read(spark, cfg, "silver", "trips").where("year != 2023 OR month != 1").count() == 0
    # foreign keys resolve
    zones = read(spark, cfg, "gold", "dim_zone")
    assert (
        read(spark, cfg, "gold", "fact_trips")
        .join(zones, F.col("pu_zone_key") == F.col("zone_key"), "left_anti")
        .count()
        == 0
    )
    for mart, rows in results["gold"]["marts"].items():
        assert rows > 0, mart

    # idempotency: re-running the month must not duplicate data
    run_pipeline(cfg, ["bronze", "silver", "gold"], MONTHS, spark=spark)
    assert read(spark, cfg, "bronze", "trips").count() == bronze
    assert read(spark, cfg, "silver", "trips").count() == silver
    assert read(spark, cfg, "gold", "fact_trips").count() == fact
