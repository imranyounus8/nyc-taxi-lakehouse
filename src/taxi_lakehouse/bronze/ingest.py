"""Bronze layer: raw monthly Parquet -> Delta with one canonical schema and lineage columns."""

from __future__ import annotations

import uuid

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from taxi_lakehouse.config import Config
from taxi_lakehouse.logging_utils import get_logger, timed
from taxi_lakehouse.spark_session import last_commit_metrics

log = get_logger("bronze")

# Canonical schema. Monthly files drift (e.g. Feb-2023 ships int32 IDs, int64 passenger_count and
# `Airport_fee`; Jan-2023 ships doubles and `airport_fee`), so every file is cast to this.
TRIP_SCHEMA = StructType(
    [
        StructField("VendorID", IntegerType()),
        StructField("tpep_pickup_datetime", TimestampType()),
        StructField("tpep_dropoff_datetime", TimestampType()),
        StructField("passenger_count", IntegerType()),
        StructField("trip_distance", DoubleType()),
        StructField("RatecodeID", IntegerType()),
        StructField("store_and_fwd_flag", StringType()),
        StructField("PULocationID", IntegerType()),
        StructField("DOLocationID", IntegerType()),
        StructField("payment_type", IntegerType()),
        StructField("fare_amount", DoubleType()),
        StructField("extra", DoubleType()),
        StructField("mta_tax", DoubleType()),
        StructField("tip_amount", DoubleType()),
        StructField("tolls_amount", DoubleType()),
        StructField("improvement_surcharge", DoubleType()),
        StructField("total_amount", DoubleType()),
        StructField("congestion_surcharge", DoubleType()),
        StructField("airport_fee", DoubleType()),
    ]
)
METADATA_COLUMNS = ["_source_file", "_ingested_at", "_batch_id"]
PARTITION_COLUMNS = ["year", "month"]
ZONE_SCHEMA = StructType(
    [
        StructField("LocationID", IntegerType(), False),
        StructField("Borough", StringType()),
        StructField("Zone", StringType()),
        StructField("service_zone", StringType()),
    ]
)


def normalize_schema(df: DataFrame, schema: StructType = TRIP_SCHEMA) -> DataFrame:
    """Match columns case-insensitively, cast to ``schema`` and fill missing columns with nulls.

    Columns not in the canonical schema are dropped (and logged) so drift never leaks downstream.
    """
    by_lower = {c.lower(): c for c in df.columns}
    unknown = sorted(set(by_lower) - {f.name.lower() for f in schema})
    if unknown:
        log.warning("dropping unknown columns", extra={"columns": unknown})
    cols: list[Column] = []
    for f in schema:
        src = by_lower.get(f.name.lower())
        expr = F.col(f"`{src}`") if src else F.lit(None)
        cols.append(expr.cast(f.dataType).alias(f.name))
    return df.select(*cols)


def add_metadata(df: DataFrame, source_file: str, batch_id: str) -> DataFrame:
    pickup = F.col("tpep_pickup_datetime")
    return df.select(
        "*",
        F.lit(source_file).alias("_source_file"),
        F.current_timestamp().alias("_ingested_at"),
        F.lit(batch_id).alias("_batch_id"),
        F.year(pickup).alias("year"),
        F.month(pickup).alias("month"),
    )


def ingest_trips(spark: SparkSession, cfg: Config, year: int, month: int, batch_id: str | None = None) -> int:
    """Ingest one monthly file. Idempotent: rows from the same source file are atomically replaced."""
    src = cfg.trip_path(year, month)
    if not src.exists():
        raise FileNotFoundError(f"{src} not found - run scripts/download_data.py first")
    target = cfg.table("bronze", "trips")
    batch_id = batch_id or uuid.uuid4().hex
    with timed(log, "bronze.trips", file=src.name, batch_id=batch_id) as res:
        df = add_metadata(normalize_schema(spark.read.parquet(str(src))), src.name, batch_id)
        (
            df.write.format("delta")
            .mode("overwrite")
            # replaceWhere on a data column: re-delivering a file replaces exactly its rows in one commit
            .option("replaceWhere", f"_source_file = '{src.name}'")
            .partitionBy(*PARTITION_COLUMNS)
            .save(target)
        )
        res["rows"] = int(last_commit_metrics(spark, target).get("numOutputRows", 0))
    return res["rows"]


def ingest_zones(spark: SparkSession, cfg: Config) -> int:
    target = cfg.table("bronze", "zones")
    with timed(log, "bronze.zones", file=cfg.zone_path.name) as res:
        df = spark.read.csv(str(cfg.zone_path), header=True, schema=ZONE_SCHEMA)
        df = df.withColumn("_source_file", F.lit(cfg.zone_path.name)).withColumn("_ingested_at", F.current_timestamp())
        df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(target)
        res["rows"] = int(last_commit_metrics(spark, target).get("numOutputRows", 0))
    return res["rows"]


def run(spark: SparkSession, cfg: Config, months: list[tuple[int, int]]) -> dict[str, int]:
    batch_id = uuid.uuid4().hex
    out = {"zones": ingest_zones(spark, cfg)}
    for year, month in months:
        out[f"{year}-{month:02d}"] = ingest_trips(spark, cfg, year, month, batch_id)
    return out
