"""Silver layer: validate, deduplicate and enrich bronze trips, one month at a time."""

from __future__ import annotations

import json

from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from taxi_lakehouse.config import Config
from taxi_lakehouse.delta_utils import merge_upsert, overwrite_partition
from taxi_lakehouse.logging_utils import get_logger, timed
from taxi_lakehouse.silver import quality

log = get_logger("silver")

DEDUP_KEY = [
    "VendorID",
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "PULocationID",
    "DOLocationID",
    "total_amount",
]
_DROP = ["_ingested_at", "_batch_id"]


def deduplicate(df: DataFrame) -> DataFrame:
    return df.dropDuplicates(DEDUP_KEY)


def add_derived_columns(df: DataFrame) -> DataFrame:
    duration = F.round(quality.duration_minutes(), 2)
    pickup = F.col("tpep_pickup_datetime")
    return (
        df.withColumn("trip_duration_min", duration)
        .withColumn(
            "avg_speed_mph",
            F.when(
                F.col("trip_duration_min") > 0, F.round(F.col("trip_distance") / (F.col("trip_duration_min") / 60.0), 2)
            ),
        )
        .withColumn("pickup_hour", F.hour(pickup))
        .withColumn("pickup_dow", F.dayofweek(pickup))  # 1 = Sunday ... 7 = Saturday
        .withColumn("is_weekend", F.dayofweek(pickup).isin(1, 7))
        .withColumn(
            "tip_pct",
            F.when(F.col("fare_amount") > 0, F.round(F.col("tip_amount") / F.col("fare_amount") * 100, 2)),
        )
        .withColumn("passenger_count_missing", F.col("passenger_count").isNull())
    )


def zone_ids(spark: SparkSession, cfg: Config) -> list[int]:
    zones = spark.read.format("delta").load(cfg.table("bronze", "zones"))
    return [r.LocationID for r in zones.select("LocationID").collect()]


def process_month(spark: SparkSession, cfg: Config, year: int, month: int, ids: list[int]) -> dict:
    source_file = cfg.trip_path(year, month).name
    rules = quality.build_rules(cfg.quality, year, month, ids)
    with timed(log, "silver.month", month=f"{year}-{month:02d}") as res:
        # Bronze is partitioned by pickup month, but a file also carries stray rows from other months.
        # Filtering on _source_file keeps them (so they can be rejected) and Delta data-skipping on the
        # file-level min/max stats of _source_file still avoids reading unrelated files.
        bronze = (
            spark.read.format("delta").load(cfg.table("bronze", "trips")).where(F.col("_source_file") == source_file)
        )
        flagged = (
            quality.apply_rules(bronze, rules)
            .withColumn("year", F.lit(year))
            .withColumn("month", F.lit(month))
            .persist(StorageLevel.MEMORY_AND_DISK)
        )
        stats = quality.summarize(flagged, rules)

        rejected = flagged.where(F.size(quality.REJECTION_COL) > 0).drop(*_DROP)
        overwrite_partition(rejected, cfg.table("silver", "trips_rejected"), year, month)

        valid = deduplicate(flagged.where(F.size(quality.REJECTION_COL) == 0).drop(quality.REJECTION_COL, *_DROP))
        valid = add_derived_columns(valid)
        written = write_valid(spark, cfg, valid, year, month)
        flagged.unpersist()

        stats.update(written)
        stats["duplicates_removed"] = stats["rows_valid"] - written["rows_written"]
        stats["rejection_rate"] = round(stats["rows_rejected"] / max(stats["rows_in"], 1), 6)
        write_dq_summary(spark, cfg, year, month, stats)
        res.update(stats)
    return stats


def write_valid(spark: SparkSession, cfg: Config, valid: DataFrame, year: int, month: int) -> dict[str, int]:
    """MERGE on the dedup key: re-running or re-delivering a month never duplicates silver rows."""
    m = merge_upsert(valid, cfg.table("silver", "trips"), DEDUP_KEY, year, month)
    return {"rows_written": m["rows_source"], "rows_inserted": m["rows_inserted"], "rows_updated": m["rows_updated"]}


def write_dq_summary(spark: SparkSession, cfg: Config, year: int, month: int, stats: dict) -> None:
    cfg.reports_dir.mkdir(parents=True, exist_ok=True)
    record = {"year": year, "month": month, **stats}
    with open(quality.report_path(cfg, year, month), "w") as fh:
        json.dump(record, fh, indent=2)
    df = spark.createDataFrame([record]).withColumn("computed_at", F.current_timestamp())
    overwrite_partition(df, cfg.table("silver", "dq_summary"), year, month, merge_schema=True)


def run(spark: SparkSession, cfg: Config, months: list[tuple[int, int]]) -> dict[str, dict]:
    ids = zone_ids(spark, cfg)
    return {f"{y}-{m:02d}": process_month(spark, cfg, y, m, ids) for y, m in months}
