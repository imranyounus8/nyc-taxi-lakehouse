"""Data-quality rules for silver.

Each rule is a small named function returning a boolean Column that is TRUE when a row PASSES.
NULL results are treated as failures, so a missing timestamp can never slip through a comparison.
"""

from __future__ import annotations

import json
from collections.abc import Callable, Iterable
from dataclasses import dataclass

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from taxi_lakehouse.config import Config, QualityConfig
from taxi_lakehouse.logging_utils import get_logger

log = get_logger("quality")


def _pickup() -> Column:
    return F.col("tpep_pickup_datetime")


def _dropoff() -> Column:
    return F.col("tpep_dropoff_datetime")


REJECTION_COL = "rejection_reason"


def duration_minutes() -> Column:
    return (_dropoff().cast("long") - _pickup().cast("long")) / 60.0


# --- rules ---------------------------------------------------------------------------------------
def timestamps_not_null() -> Column:
    return _pickup().isNotNull() & _dropoff().isNotNull()


def dropoff_after_pickup() -> Column:
    return _dropoff() > _pickup()


def pickup_in_file_month(year: int, month: int) -> Column:
    return (F.year(_pickup()) == year) & (F.month(_pickup()) == month)


def duration_in_range(min_minutes: float, max_minutes: float) -> Column:
    return duration_minutes().between(min_minutes, max_minutes)


def distance_in_range(max_miles: float) -> Column:
    return (F.col("trip_distance") > 0) & (F.col("trip_distance") < max_miles)


def amounts_non_negative() -> Column:
    return (F.col("fare_amount") >= 0) & (F.col("total_amount") >= 0)


def passenger_count_in_range(lo: int, hi: int) -> Column:
    """NULL passenger_count is allowed (flagged separately via ``passenger_count_missing``)."""
    return F.col("passenger_count").isNull() | F.col("passenger_count").between(lo, hi)


def locations_in_zone_lookup(zone_ids: Iterable[int]) -> Column:
    ids = sorted(set(zone_ids))  # 265 ids -> an InSet filter, no join or UDF needed
    return F.col("PULocationID").isin(ids) & F.col("DOLocationID").isin(ids)


@dataclass(frozen=True)
class Rule:
    name: str
    check: Callable[[], Column]


def build_rules(q: QualityConfig, year: int, month: int, zone_ids: Iterable[int]) -> list[Rule]:
    zone_ids = list(zone_ids)
    return [
        Rule("timestamps_not_null", timestamps_not_null),
        Rule("dropoff_after_pickup", dropoff_after_pickup),
        Rule("pickup_in_file_month", lambda: pickup_in_file_month(year, month)),
        Rule("duration_1min_to_6h", lambda: duration_in_range(q.min_duration_min, q.max_duration_min)),
        Rule("distance_0_to_200mi", lambda: distance_in_range(q.max_distance_miles)),
        Rule("amounts_non_negative", amounts_non_negative),
        Rule("passenger_count_1_to_8", lambda: passenger_count_in_range(q.min_passengers, q.max_passengers)),
        Rule("location_in_zone_lookup", lambda: locations_in_zone_lookup(zone_ids)),
    ]


def apply_rules(df: DataFrame, rules: list[Rule]) -> DataFrame:
    """Add ``rejection_reason``: array of every failed rule name (empty array = valid row)."""
    failures = [F.when(~F.coalesce(r.check(), F.lit(False)), F.lit(r.name)) for r in rules]
    return df.withColumn(REJECTION_COL, F.array_compact(F.array(*failures)))


def summarize(flagged: DataFrame, rules: list[Rule]) -> dict[str, int]:
    """One aggregation pass: rows in / valid / rejected, NULL passengers and failures per rule."""
    reasons = F.col(REJECTION_COL)
    aggs = [
        F.count(F.lit(1)).alias("rows_in"),
        F.sum((F.size(reasons) == 0).cast("long")).alias("rows_valid"),
        F.sum((F.size(reasons) > 0).cast("long")).alias("rows_rejected"),
        F.sum(F.col("passenger_count").isNull().cast("long")).alias("passenger_count_null"),
    ] + [F.sum(F.array_contains(reasons, r.name).cast("long")).alias(f"failed_{r.name}") for r in rules]
    row = flagged.agg(*aggs).first()
    return {k: int(v or 0) for k, v in row.asDict().items()} if row else {}


# --- gate ----------------------------------------------------------------------------------------
def report_path(cfg: Config, year: int, month: int) -> str:
    return str(cfg.reports_dir / f"dq_{year}-{month:02d}.json")


def check_gate(cfg: Config, months: list[tuple[int, int]]) -> dict[str, float]:
    """Fail (raise) if any month's rejection rate exceeds ``quality.max_rejection_rate``."""
    rates: dict[str, float] = {}
    for year, month in months:
        with open(report_path(cfg, year, month)) as fh:
            report = json.load(fh)
        rates[f"{year}-{month:02d}"] = report["rejection_rate"]
    breaches = {k: v for k, v in rates.items() if v > cfg.quality.max_rejection_rate}
    log.info("dq.gate", extra={"rates": rates, "threshold": cfg.quality.max_rejection_rate})
    if breaches:
        raise ValueError(f"rejection rate above {cfg.quality.max_rejection_rate:.1%}: {breaches}")
    return rates
