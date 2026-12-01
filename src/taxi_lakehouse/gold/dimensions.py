"""Gold dimensions: zone, date, payment type, vendor."""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from taxi_lakehouse.config import Config
from taxi_lakehouse.logging_utils import get_logger, timed

log = get_logger("gold.dimensions")

# Codes from the TLC yellow-taxi data dictionary. 0 appears in 2023 data; the current dictionary
# documents it as "Flex Fare trip".
PAYMENT_TYPES = [
    (0, "Flex Fare trip"),
    (1, "Credit card"),
    (2, "Cash"),
    (3, "No charge"),
    (4, "Dispute"),
    (5, "Unknown"),
    (6, "Voided trip"),
]
VENDORS = [
    (1, "Creative Mobile Technologies, LLC"),
    (2, "Curb Mobility, LLC"),
    (6, "Myle Technologies Inc"),
    (7, "Helix"),
]


def build_dim_zone(spark: SparkSession, cfg: Config) -> DataFrame:
    zones = spark.read.format("delta").load(cfg.table("bronze", "zones"))
    return zones.select(
        F.col("LocationID").alias("zone_key"),  # TLC LocationID is stable, so it doubles as the key
        F.col("Borough").alias("borough"),
        F.col("Zone").alias("zone"),
        F.col("service_zone"),
        F.col("LocationID").isin(1, 132, 138).alias("is_airport"),
    )


def build_dim_date(spark: SparkSession, year: int) -> DataFrame:
    days = spark.sql(f"SELECT explode(sequence(DATE'{year}-01-01', DATE'{year}-12-31', INTERVAL 1 DAY)) AS date")
    d = F.col("date")
    return days.select(
        F.date_format(d, "yyyyMMdd").cast("int").alias("date_key"),
        d,
        F.year(d).alias("year"),
        F.quarter(d).alias("quarter"),
        F.month(d).alias("month"),
        F.date_format(d, "MMMM").alias("month_name"),
        F.dayofmonth(d).alias("day_of_month"),
        F.dayofweek(d).alias("day_of_week"),
        F.date_format(d, "EEEE").alias("day_name"),
        F.weekofyear(d).alias("week_of_year"),
        F.dayofweek(d).isin(1, 7).alias("is_weekend"),
    )


def build_dim_payment_type(spark: SparkSession) -> DataFrame:
    return spark.createDataFrame(PAYMENT_TYPES, "payment_type_key INT, payment_type_name STRING")


def build_dim_vendor(spark: SparkSession) -> DataFrame:
    return spark.createDataFrame(VENDORS, "vendor_key INT, vendor_name STRING")


def run(spark: SparkSession, cfg: Config) -> dict[str, int]:
    dims = {
        "dim_zone": build_dim_zone(spark, cfg),
        "dim_date": build_dim_date(spark, cfg.year),
        "dim_payment_type": build_dim_payment_type(spark),
        "dim_vendor": build_dim_vendor(spark),
    }
    counts: dict[str, int] = {}
    for name, df in dims.items():
        with timed(log, "gold.dimension", table=name) as res:
            df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(cfg.table("gold", name))
            counts[name] = res["rows"] = df.count()
    return counts
