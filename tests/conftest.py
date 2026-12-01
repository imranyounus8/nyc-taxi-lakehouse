from __future__ import annotations

import dataclasses
from collections.abc import Iterator
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from taxi_lakehouse.config import Config, load_config
from taxi_lakehouse.spark_session import build_spark

DATA_DIR = Path(__file__).parent / "data"


@pytest.fixture(scope="session")
def base_config(tmp_path_factory: pytest.TempPathFactory) -> Config:
    tmp = tmp_path_factory.mktemp("lakehouse")
    return dataclasses.replace(load_config(), raw_dir=DATA_DIR, lakehouse_dir=tmp)


@pytest.fixture(scope="session")
def spark(base_config: Config) -> Iterator[SparkSession]:
    cfg = dataclasses.replace(
        base_config, spark=dataclasses.replace(base_config.spark, master="local[2]", driver_memory="1g")
    )
    session = build_spark(
        cfg,
        "tests",
        {"spark.sql.shuffle.partitions": "2", "spark.ui.enabled": "false", "spark.sql.adaptive.enabled": "false"},
    )
    yield session
    session.stop()
