"""Gold fact table: one row per valid trip with foreign keys to every dimension."""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from taxi_lakehouse.config import Config
from taxi_lakehouse.delta_utils import overwrite_partition
from taxi_lakehouse.logging_utils import get_logger, timed
from taxi_lakehouse.silver.clean import DEDUP_KEY
from taxi_lakehouse.spark_session import last_commit_metrics

log = get_logger("gold.facts")

MEASURES = [
    "passenger_count",
    "trip_distance",
    "trip_duration_min",
    "avg_speed_mph",
    "fare_amount",
    "extra",
    "mta_tax",
    "tip_amount",
    "tolls_amount",
    "improvement_surcharge",
    "congestion_surcharge",
    "airport_fee",
    "total_amount",
    "tip_pct",
]


def trip_id(cols: list[str] = DEDUP_KEY) -> F.Column:
    """Deterministic surrogate key: SHA-256 of the business (dedup) key, NULL-safe."""
    return F.sha2(F.concat_ws("|", *[F.coalesce(F.col(c).cast("string"), F.lit("~")) for c in cols]), 256)


def build_fact(silver: DataFrame) -> DataFrame:
    return silver.select(
        trip_id().alias("trip_id"),
        F.date_format("tpep_pickup_datetime", "yyyyMMdd").cast("int").alias("date_key"),
        F.col("VendorID").alias("vendor_key"),
        F.col("payment_type").alias("payment_type_key"),
        F.col("PULocationID").alias("pu_zone_key"),
        F.col("DOLocationID").alias("do_zone_key"),
        F.col("RatecodeID").alias("ratecode_id"),
        F.col("tpep_pickup_datetime").alias("pickup_ts"),
        F.col("tpep_dropoff_datetime").alias("dropoff_ts"),
        "pickup_hour",
        "pickup_dow",
        "is_weekend",
        *MEASURES,
        "year",
        "month",
    )


def run(spark: SparkSession, cfg: Config, months: list[tuple[int, int]]) -> dict[str, int]:
    path = cfg.table("gold", "fact_trips")
    out: dict[str, int] = {}
    for year, month in months:
        with timed(log, "gold.fact_trips", month=f"{year}-{month:02d}") as res:
            # Partition filter on year/month -> Delta prunes every other month's files.
            silver = (
                spark.read.format("delta")
                .load(cfg.table("silver", "trips"))
                .where((F.col("year") == year) & (F.col("month") == month))
            )
            overwrite_partition(build_fact(silver), path, year, month)
            out[f"{year}-{month:02d}"] = res["rows"] = int(last_commit_metrics(spark, path).get("numOutputRows", 0))
    return out
