"""Load gold dimensions, marts and the fact table into PostgreSQL over JDBC.

* Dimensions: staged with Spark JDBC, then ``INSERT ... ON CONFLICT DO UPDATE`` (FK-safe upsert).
* Marts: small full refreshes -> ``TRUNCATE`` + append (keeps DDL, PKs and indexes intact).
* Fact: per-month ``DELETE`` + append, so re-loading a month is idempotent and incremental.
"""

from __future__ import annotations

from pathlib import Path

import psycopg2
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from taxi_lakehouse.config import Config
from taxi_lakehouse.logging_utils import get_logger, timed

log = get_logger("load.postgres")

DIMENSIONS = {
    "dim_zone": ["zone_key"],
    "dim_date": ["date_key"],
    "dim_payment_type": ["payment_type_key"],
    "dim_vendor": ["vendor_key"],
}
MARTS = [
    "hourly_demand_by_borough",
    "top_routes",
    "daily_revenue_rolling",
    "tip_behaviour_by_payment",
    "airport_trips_summary",
]


def connect(cfg: Config) -> psycopg2.extensions.connection:
    pg = cfg.postgres
    return psycopg2.connect(host=pg.host, port=pg.port, dbname=pg.database, user=pg.user, password=pg.password)


def execute_sql(cfg: Config, sql: str, params: tuple | None = None) -> None:
    with connect(cfg) as conn, conn.cursor() as cur:
        cur.execute(sql, params)


def run_sql_file(cfg: Config, name: str) -> None:
    execute_sql(cfg, Path(cfg.base_dir, "sql", "postgres", name).read_text())


def jdbc_write(df: DataFrame, cfg: Config, table: str, mode: str = "append", truncate: bool = False) -> None:
    pg = cfg.postgres
    url = pg.url + ("&" if "?" in pg.url else "?") + "reWriteBatchedInserts=true"
    (
        df.repartition(pg.num_partitions)  # = number of parallel JDBC connections
        .write.format("jdbc")
        .option("url", url)
        .option("dbtable", f"{pg.schema}.{table}")
        .option("user", pg.user)
        .option("password", pg.password)
        .option("driver", "org.postgresql.Driver")
        .option("batchsize", pg.batch_size)
        .option("truncate", str(truncate).lower())
        .mode(mode)
        .save()
    )


def upsert_dimension(spark: SparkSession, cfg: Config, table: str, keys: list[str]) -> int:
    df = spark.read.format("delta").load(cfg.table("gold", table))
    stage = f"stg_{table}"
    jdbc_write(df, cfg, stage, mode="overwrite")
    cols = df.columns
    updates = ", ".join(f"{c} = EXCLUDED.{c}" for c in cols if c not in keys)
    execute_sql(
        cfg,
        f"SET search_path TO {cfg.postgres.schema};"
        f"INSERT INTO {table} ({', '.join(cols)}) SELECT {', '.join(cols)} FROM {stage} "
        f"ON CONFLICT ({', '.join(keys)}) DO UPDATE SET {updates};"
        f"DROP TABLE {stage};",
    )
    return df.count()


def load_mart(spark: SparkSession, cfg: Config, mart: str) -> int:
    df = spark.read.format("delta").load(cfg.table("gold/marts", mart))
    execute_sql(cfg, f"TRUNCATE {cfg.postgres.schema}.{mart} RESTART IDENTITY")
    jdbc_write(df, cfg, mart)
    return df.count()


def load_fact_month(spark: SparkSession, cfg: Config, year: int, month: int) -> int:
    df = (
        spark.read.format("delta")
        .load(cfg.table("gold", "fact_trips"))
        .where((F.col("year") == year) & (F.col("month") == month))
    )
    execute_sql(cfg, f"DELETE FROM {cfg.postgres.schema}.fact_trips WHERE year = %s AND month = %s", (year, month))
    jdbc_write(df, cfg, "fact_trips")
    return df.count()


def run(spark: SparkSession, cfg: Config, months: list[tuple[int, int]]) -> dict[str, int]:
    out: dict[str, int] = {}
    run_sql_file(cfg, "01_schema.sql")
    for table, keys in DIMENSIONS.items():
        with timed(log, "load.dimension", table=table) as res:
            out[table] = res["rows"] = upsert_dimension(spark, cfg, table, keys)
    for mart in MARTS:
        with timed(log, "load.mart", table=mart) as res:
            out[mart] = res["rows"] = load_mart(spark, cfg, mart)
    if cfg.postgres.load_fact:
        for year, month in months:
            with timed(log, "load.fact_trips", month=f"{year}-{month:02d}") as res:
                out[f"fact_trips_{year}-{month:02d}"] = res["rows"] = load_fact_month(spark, cfg, year, month)
        run_sql_file(cfg, "02_indexes.sql")
    return out
