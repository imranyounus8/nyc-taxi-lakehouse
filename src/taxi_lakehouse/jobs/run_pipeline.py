"""Pipeline CLI.

    python -m taxi_lakehouse.jobs.run_pipeline --layer all --months 2023-01,2023-02
    python -m taxi_lakehouse.jobs.run_pipeline --layer silver --months 2023-03
"""

from __future__ import annotations

import argparse
import sys
from collections.abc import Callable
from typing import Any

from pyspark.sql import SparkSession

from taxi_lakehouse.config import Config, load_config, parse_months
from taxi_lakehouse.logging_utils import get_logger, timed

log = get_logger("pipeline")
Months = list[tuple[int, int]]


def _bronze(spark: SparkSession, cfg: Config, months: Months) -> Any:
    from taxi_lakehouse.bronze import ingest

    return ingest.run(spark, cfg, months)


def _silver(spark: SparkSession, cfg: Config, months: Months) -> Any:
    from taxi_lakehouse.silver import clean

    return clean.run(spark, cfg, months)


def _dq_check(spark: SparkSession, cfg: Config, months: Months) -> Any:
    from taxi_lakehouse.silver import quality

    return quality.check_gate(cfg, months)


def _gold(spark: SparkSession, cfg: Config, months: Months) -> Any:
    from taxi_lakehouse.gold import dimensions, facts, marts

    return {
        "dimensions": dimensions.run(spark, cfg),
        "facts": facts.run(spark, cfg, months),
        "marts": marts.run(spark, cfg),
    }


def _load(spark: SparkSession, cfg: Config, months: Months) -> Any:
    from taxi_lakehouse.load import postgres

    return postgres.run(spark, cfg)


LAYERS: dict[str, Callable[[SparkSession, Config, Months], Any]] = {
    "bronze": _bronze,
    "silver": _silver,
    "dq_check": _dq_check,
    "gold": _gold,
    "load": _load,
}
ALL = ["bronze", "silver", "dq_check", "gold", "load"]


def run_pipeline(cfg: Config, layers: list[str], months: Months, spark: SparkSession | None = None) -> dict:
    from taxi_lakehouse.spark_session import build_spark

    needs_spark = any(layer != "dq_check" for layer in layers)
    spark = spark or (build_spark(cfg, "-".join(layers)) if needs_spark else None)
    results: dict[str, Any] = {}
    with timed(log, "pipeline.done", layers=layers, months=[f"{y}-{m:02d}" for y, m in months]) as res:
        for layer in layers:
            with timed(log, f"layer.{layer}.done") as lres:
                results[layer] = LAYERS[layer](spark, cfg, months)  # type: ignore[arg-type]
                lres["result"] = results[layer]
        res["ok"] = True
    return results


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="NYC taxi lakehouse pipeline")
    parser.add_argument("--layer", choices=[*LAYERS, "all"], default="all")
    parser.add_argument("--months", help="e.g. 2023-03 or 2023-01,2023-02 (default: config.yaml)")
    parser.add_argument("--config", help="path to config.yaml")
    parser.add_argument("--skip-load", action="store_true", help="with --layer all: skip PostgreSQL")
    args = parser.parse_args(argv)

    cfg = load_config(args.config)
    layers = ALL if args.layer == "all" else [args.layer]
    if args.skip_load:
        layers = [layer for layer in layers if layer != "load"]
    try:
        run_pipeline(cfg, layers, parse_months(args.months, cfg))
    except Exception:
        log.exception("pipeline.failed")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
