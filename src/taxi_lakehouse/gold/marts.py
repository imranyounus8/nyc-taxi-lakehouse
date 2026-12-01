"""Gold marts: Spark SQL files in sql/marts/ executed against registered gold views."""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from taxi_lakehouse.config import Config
from taxi_lakehouse.logging_utils import get_logger, timed

log = get_logger("gold.marts")
DIMENSIONS = ["dim_zone", "dim_date", "dim_payment_type", "dim_vendor"]


def sql_dir(cfg: Config) -> Path:
    return cfg.base_dir / "sql" / "marts"


def enrich_trips(fact: DataFrame, dim_zone: DataFrame, broadcast: bool = True) -> DataFrame:
    """Attach pickup/dropoff zone attributes. dim_zone has 265 rows, so it is explicitly broadcast:
    every executor gets a copy and the multi-million-row fact is never shuffled for the join."""

    def side(prefix: str) -> DataFrame:
        z = dim_zone.select(
            F.col("zone_key").alias(f"{prefix}_zone_key"),
            F.col("borough").alias(f"{prefix}_borough"),
            F.col("zone").alias(f"{prefix}_zone"),
            F.col("service_zone").alias(f"{prefix}_service_zone"),
        )
        return F.broadcast(z) if broadcast else z

    return fact.join(side("pu"), "pu_zone_key", "left").join(side("do"), "do_zone_key", "left")


def register_views(spark: SparkSession, cfg: Config, broadcast: bool = True) -> None:
    read = lambda layer, name: spark.read.format("delta").load(cfg.table(layer, name))  # noqa: E731
    fact = read("gold", "fact_trips")
    fact.createOrReplaceTempView("fact_trips")
    for dim in DIMENSIONS:
        read("gold", dim).createOrReplaceTempView(dim)
    enrich_trips(fact, read("gold", "dim_zone"), broadcast).createOrReplaceTempView("trips_enriched")


def mart_files(cfg: Config) -> list[Path]:
    return sorted(sql_dir(cfg).glob("*.sql"))


def mart_name(path: Path) -> str:
    return path.stem.split("_", 1)[1]  # "01_top_routes.sql" -> "top_routes"


def run(spark: SparkSession, cfg: Config, register: bool = True, target_layer: str = "gold/marts") -> dict:
    if register:
        register_views(spark, cfg)
    out: dict[str, int] = {}
    for path in mart_files(cfg):
        name = mart_name(path)
        with timed(log, "gold.mart", mart=name) as res:
            df = spark.sql(path.read_text())
            target = str(cfg.lakehouse_dir / target_layer / name)
            df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(target)
            out[name] = res["rows"] = spark.read.format("delta").load(target).count()
    return out
