"""SparkSession factory with Delta Lake configured from :class:`Config`."""

from __future__ import annotations

import os
import sys

from delta import configure_spark_with_delta_pip
from delta.tables import DeltaTable
from pyspark.sql import SparkSession

from taxi_lakehouse.config import Config


def build_spark(cfg: Config, app_suffix: str = "", extra_conf: dict[str, str] | None = None) -> SparkSession:
    # Python workers must use the driver's interpreter (avoids PYTHON_VERSION_MISMATCH).
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    builder = (
        SparkSession.builder.appName(f"{cfg.spark.app_name}{'-' + app_suffix if app_suffix else ''}")
        .master(cfg.spark.master)
        .config("spark.driver.memory", cfg.spark.driver_memory)
        .config("spark.executor.memory", cfg.spark.executor_memory)
        .config("spark.sql.shuffle.partitions", str(cfg.spark.shuffle_partitions))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.warehouse.dir", str(cfg.lakehouse_dir / "_warehouse"))
    )
    for key, value in {**cfg.spark.conf, **(extra_conf or {})}.items():
        builder = builder.config(key, value)
    spark = configure_spark_with_delta_pip(builder, extra_packages=cfg.spark.packages).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def last_commit_metrics(spark: SparkSession, path: str) -> dict[str, str]:
    """operationMetrics of the latest Delta commit (row counts without re-scanning data)."""
    row = DeltaTable.forPath(spark, path).history(1).select("operationMetrics").first()
    return dict(row["operationMetrics"] or {}) if row else {}
