"""Benchmark each pipeline layer and each Spark tuning technique; writes benchmarks/results.{md,json}.

Runs against an isolated copy of the lakehouse (``lakehouse/_bench``) so it never touches real tables.
Metrics per measurement: wall-clock runtime, rows processed, input bytes, shuffle read/write bytes
(summed from the Spark UI REST API for the stages that ran) and JVM peak RSS (VmHWM).

    python scripts/benchmark.py --months 2023-01,2023-02 --repeats 2
"""

from __future__ import annotations

import argparse
import dataclasses
import json
import os
import platform
import shutil
import statistics
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

import requests
from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from taxi_lakehouse.bronze import ingest
from taxi_lakehouse.config import Config, load_config, parse_months
from taxi_lakehouse.gold import dimensions, facts, marts
from taxi_lakehouse.silver import clean
from taxi_lakehouse.spark_session import build_spark

MB = 1024 * 1024


class StageMetrics:
    """Cumulative stage metrics of this application, read from the Spark UI REST API."""

    def __init__(self, spark: SparkSession) -> None:
        sc = spark.sparkContext
        self.base = f"{sc.uiWebUrl}/api/v1/applications/{sc.applicationId}"

    def totals(self) -> dict[str, int]:
        stages = requests.get(f"{self.base}/stages", params={"status": "complete"}, timeout=30).json()
        keys = ("inputBytes", "shuffleReadBytes", "shuffleWriteBytes")
        return {k: sum(int(s.get(k, 0)) for s in stages) for k in keys}


def jvm_peak_rss_mb(spark: SparkSession) -> float:
    pid = spark.sparkContext._jvm.java.lang.ProcessHandle.current().pid()  # type: ignore[union-attr]
    for line in Path(f"/proc/{pid}/status").read_text().splitlines():
        if line.startswith("VmHWM:"):
            return round(int(line.split()[1]) / 1024, 1)
    return float("nan")


class Bench:
    def __init__(self, spark: SparkSession, repeats: int) -> None:
        self.spark, self.repeats, self.metrics = spark, repeats, StageMetrics(spark)
        self.results: list[dict[str, Any]] = []

    def measure(
        self, group: str, name: str, fn: Callable[[], int], repeats: int | None = None, **extra: Any
    ) -> dict[str, Any]:
        runs = []
        for _ in range(repeats or self.repeats):
            before, start = self.metrics.totals(), time.perf_counter()
            rows = fn()
            elapsed = time.perf_counter() - start
            after = self.metrics.totals()
            runs.append({"seconds": elapsed, "rows": rows, **{k: after[k] - before[k] for k in after}})
        best = min(runs, key=lambda r: r["seconds"])
        rec = {
            "group": group,
            "name": name,
            "runs": len(runs),
            "seconds": round(best["seconds"], 2),
            "seconds_median": round(statistics.median(r["seconds"] for r in runs), 2),
            "rows": best["rows"],
            "input_mb": round(best["inputBytes"] / MB, 1),
            "shuffle_read_mb": round(best["shuffleReadBytes"] / MB, 1),
            "shuffle_write_mb": round(best["shuffleWriteBytes"] / MB, 1),
            **extra,
        }
        self.results.append(rec)
        print(json.dumps(rec), flush=True)
        return rec


def set_tuning(spark: SparkSession, aqe: bool, partitions: int, auto_broadcast: bool) -> None:
    spark.conf.set("spark.sql.adaptive.enabled", str(aqe).lower())
    spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", str(aqe).lower())
    spark.conf.set("spark.sql.adaptive.skewJoin.enabled", str(aqe).lower())
    spark.conf.set("spark.sql.shuffle.partitions", str(partitions))
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "10485760" if auto_broadcast else "-1")


def marts_workload(spark: SparkSession, cfg: Config, broadcast: bool, cache: bool) -> Callable[[], int]:
    def run() -> int:
        marts.register_views(spark, cfg, broadcast=broadcast)
        if cache:
            spark.catalog.cacheTable("trips_enriched")  # MEMORY_AND_DISK: spills instead of OOM on 8 GB
        try:
            out = marts.run(spark, cfg, register=False, target_layer="_bench_marts")
        finally:
            spark.catalog.clearCache()
        return int(spark.table("fact_trips").count()) if not out else sum(out.values())

    return run


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--months", default=None)
    parser.add_argument("--repeats", type=int, default=2)
    parser.add_argument("--out", default="benchmarks")
    args = parser.parse_args(argv)

    base_cfg = load_config()
    months = parse_months(args.months, base_cfg)
    cfg = dataclasses.replace(base_cfg, lakehouse_dir=base_cfg.lakehouse_dir / "_bench")
    shutil.rmtree(cfg.lakehouse_dir, ignore_errors=True)
    spark = build_spark(
        cfg,
        "benchmark",
        {"spark.ui.retainedStages": "100000", "spark.ui.retainedJobs": "100000", "spark.ui.enabled": "true"},
    )
    bench = Bench(spark, args.repeats)
    fact_path = cfg.table("gold", "fact_trips")

    # ---- 1. per-layer timings, fresh lakehouse, production config -----------------------------
    layer = lambda fn: bench.measure("layers", fn.__name__, fn, repeats=1)  # noqa: E731

    def bronze() -> int:
        return sum(v for k, v in ingest.run(spark, cfg, months).items() if k != "zones")

    def silver() -> int:
        return sum(v["rows_in"] for v in clean.run(spark, cfg, months).values())

    def gold_facts() -> int:
        dimensions.run(spark, cfg)
        return sum(facts.run(spark, cfg, months).values())

    def gold_marts() -> int:
        marts.run(spark, cfg)
        return int(spark.read.format("delta").load(fact_path).count())

    for fn in (bronze, silver, gold_facts, gold_marts):
        layer(fn)

    # ---- 2. tuning experiments: change ONE thing vs. an untuned baseline -----------------------
    base = {"aqe": False, "partitions": 200, "auto_broadcast": False}
    experiments: list[tuple[str, dict, bool, bool]] = [
        # name, conf overrides, explicit broadcast hint, cache enriched
        ("baseline (AQE off, 200 partitions, sort-merge join, no cache)", {}, False, False),
        ("+ broadcast join for dim_zone", {}, True, False),
        ("+ AQE (coalesce + skew join)", {"aqe": True}, False, False),
        ("+ shuffle.partitions = 64", {"partitions": 64}, False, False),
        ("+ shuffle.partitions = 16", {"partitions": 16}, False, False),
        ("+ shuffle.partitions = 8", {"partitions": 8}, False, False),
        ("+ cache trips_enriched (feeds 3 marts)", {}, False, True),
        ("all combined (broadcast + AQE + 16 partitions + cache)", {"aqe": True, "partitions": 16}, True, True),
    ]
    bench.measure("warmup", "warmup", marts_workload(spark, cfg, True, False), repeats=1)
    for name, overrides, bcast, cache in experiments:
        set_tuning(spark, **{**base, **overrides})
        bench.measure("marts", name, marts_workload(spark, cfg, bcast, cache))

    # ---- 3. partition pruning ----------------------------------------------------------------
    set_tuning(spark, aqe=True, partitions=16, auto_broadcast=True)
    fact = lambda: spark.read.format("delta").load(fact_path)  # noqa: E731
    y, m = months[-1]
    agg = [F.count("*").alias("trips"), F.sum("total_amount").alias("revenue")]
    # date_format() on the timestamp hides the predicate from both partition pruning and data skipping.
    no_prune = lambda: len(  # noqa: E731
        fact().where(F.date_format("pickup_ts", "yyyy-MM") == f"{y}-{m:02d}").groupBy("pu_zone_key").agg(*agg).collect()
    )
    prune = lambda: len(
        fact()
        .where((F.col("year") == y) & (F.col("month") == m))  # noqa: E731
        .groupBy("pu_zone_key")
        .agg(*agg)
        .collect()
    )
    bench.measure("pruning", f"filter on date_format(pickup_ts) for {y}-{m:02d} (no pruning)", no_prune)
    bench.measure("pruning", f"filter on partition columns year/month = {y}-{m:02d}", prune)

    # ---- 4. OPTIMIZE + ZORDER on the fact table ------------------------------------------------
    point = lambda: (
        fact()
        .where(F.col("pu_zone_key") == 132)
        .agg(  # noqa: E731
            F.count("*"), F.avg("total_amount"), F.avg("trip_duration_min")
        )
        .first()[0]
    )
    num_files = lambda: DeltaTable.forPath(spark, fact_path).detail().first()["numFiles"]  # noqa: E731
    bench.measure("zorder", "JFK pickups (pu_zone_key = 132) before OPTIMIZE", point, files=num_files())
    # Smaller target files so Z-ordering yields several files per month whose min/max stats can skip.
    spark.conf.set("spark.databricks.delta.optimize.maxFileSize", str(32 * MB))
    bench.measure(
        "zorder",
        "OPTIMIZE ZORDER BY (pu_zone_key)",
        lambda: int(
            DeltaTable.forPath(spark, fact_path)
            .optimize()
            .executeZOrderBy("pu_zone_key")
            .first()["metrics"]["numFilesAdded"]
        ),
        repeats=1,
    )
    bench.measure("zorder", "JFK pickups (pu_zone_key = 132) after OPTIMIZE ZORDER", point, files=num_files())

    env = {
        "months": [f"{y}-{m:02d}" for y, m in months],
        "cpu_count": os.cpu_count(),
        "total_ram_gb": round(os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES") / 1e9, 1),
        "platform": platform.platform(),
        "spark": spark.version,
        "master": cfg.spark.master,
        "driver_memory": cfg.spark.driver_memory,
        "jvm_peak_rss_mb": jvm_peak_rss_mb(spark),
        "repeats": args.repeats,
    }
    out = Path(base_cfg.base_dir, args.out)
    out.mkdir(exist_ok=True)
    (out / "results.json").write_text(json.dumps({"env": env, "results": bench.results}, indent=2))
    (out / "results.md").write_text(render_markdown(env, bench.results))
    spark.stop()
    return 0


def render_markdown(env: dict, results: list[dict]) -> str:
    lines = [
        "# Benchmark results",
        "",
        "Generated by `scripts/benchmark.py` (best of N runs; median also shown).",
        "",
        "| setting | value |",
        "|---|---|",
    ]
    lines += [f"| {k} | {v} |" for k, v in env.items()]
    for group in ("layers", "marts", "pruning", "zorder"):
        rows = [r for r in results if r["group"] == group]
        base = rows[0]["seconds"] if rows else 1
        lines += [
            "",
            f"## {group}",
            "",
            "| measurement | best s | median s | vs first | rows | input MB | shuffle read MB "
            "| shuffle write MB | files |",
            "|---|---|---|---|---|---|---|---|---|",
        ]
        for r in rows:
            files = r.get("files", "")
            speed = f"{base / r['seconds']:.2f}x" if r["seconds"] else "-"
            lines.append(
                f"| {r['name']} | {r['seconds']} | {r['seconds_median']} | {speed} | {r['rows']:,} "
                f"| {r['input_mb']} | {r['shuffle_read_mb']} | {r['shuffle_write_mb']} | {files} |"
            )
    return "\n".join(lines) + "\n"


if __name__ == "__main__":
    raise SystemExit(main())
