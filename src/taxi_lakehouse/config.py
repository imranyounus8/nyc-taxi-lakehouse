"""Typed configuration loaded from YAML with ``${VAR:-default}`` environment substitution."""

from __future__ import annotations

import os
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml

_ENV_PATTERN = re.compile(r"\$\{([A-Z0-9_]+)(?::-([^}]*))?\}")
DEFAULT_CONFIG = Path(os.environ.get("TAXI_CONFIG", Path(__file__).resolve().parents[2] / "config.yaml"))


def _expand_env(value: Any) -> Any:
    if isinstance(value, str):
        return _ENV_PATTERN.sub(lambda m: os.environ.get(m.group(1), m.group(2) or ""), value)
    if isinstance(value, dict):
        return {k: _expand_env(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_expand_env(v) for v in value]
    return value


@dataclass(frozen=True)
class SparkConfig:
    app_name: str
    master: str
    driver_memory: str
    executor_memory: str
    shuffle_partitions: int
    packages: list[str] = field(default_factory=list)
    conf: dict[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class QualityConfig:
    max_rejection_rate: float
    min_duration_min: float
    max_duration_min: float
    max_distance_miles: float
    min_passengers: int
    max_passengers: int


@dataclass(frozen=True)
class PostgresConfig:
    url: str
    host: str
    port: int
    database: str
    user: str
    password: str
    schema: str
    batch_size: int
    num_partitions: int
    load_fact: bool


@dataclass(frozen=True)
class Config:
    base_dir: Path
    year: int
    months: list[int]
    raw_dir: Path
    lakehouse_dir: Path
    trip_file: str
    zone_file: str
    spark: SparkConfig
    quality: QualityConfig
    postgres: PostgresConfig

    # --- derived table locations -------------------------------------------------
    def table(self, layer: str, name: str) -> str:
        return str(self.lakehouse_dir / layer / name)

    @property
    def reports_dir(self) -> Path:
        return self.lakehouse_dir / "_reports"

    def trip_path(self, year: int, month: int) -> Path:
        return self.raw_dir / self.trip_file.format(year=year, month=month)

    @property
    def zone_path(self) -> Path:
        return self.raw_dir / self.zone_file


def _resolve(base: Path, value: str) -> Path:
    path = Path(value)
    return path if path.is_absolute() else (base / path).resolve()


def load_config(path: str | Path | None = None) -> Config:
    """Load ``config.yaml`` (or ``$TAXI_CONFIG``) into a :class:`Config`."""
    cfg_path = Path(path or DEFAULT_CONFIG).resolve()
    raw = _expand_env(yaml.safe_load(cfg_path.read_text()))
    base = cfg_path.parent
    q, pg, sp = raw["quality"], raw["postgres"], raw["spark"]
    return Config(
        base_dir=base,
        year=int(raw["project"]["year"]),
        months=[int(m) for m in raw["project"]["months"]],
        raw_dir=_resolve(base, raw["paths"]["raw"]),
        lakehouse_dir=_resolve(base, raw["paths"]["lakehouse"]),
        trip_file=raw["sources"]["trip_file"],
        zone_file=raw["sources"]["zone_file"],
        spark=SparkConfig(
            app_name=sp["app_name"],
            master=sp["master"],
            driver_memory=sp["driver_memory"],
            executor_memory=sp["executor_memory"],
            shuffle_partitions=int(sp["shuffle_partitions"]),
            packages=list(sp.get("packages") or []),
            conf={k: str(v) for k, v in (sp.get("conf") or {}).items()},
        ),
        quality=QualityConfig(
            **{k: float(v) for k, v in q.items()}
            | {"min_passengers": int(q["min_passengers"]), "max_passengers": int(q["max_passengers"])}
        ),
        postgres=PostgresConfig(
            url=pg["url"],
            host=pg["host"],
            port=int(pg["port"]),
            database=pg["database"],
            user=pg["user"],
            password=pg["password"],
            schema=pg["schema"],
            batch_size=int(pg["batch_size"]),
            num_partitions=int(pg["num_partitions"]),
            load_fact=str(pg["load_fact"]).lower() == "true",
        ),
    )


def parse_months(spec: str | None, cfg: Config) -> list[tuple[int, int]]:
    """Parse ``--months``: ``2023-03``, ``2023-01,2023-02``, ``1-3`` or None (config default)."""
    if not spec:
        return [(cfg.year, m) for m in cfg.months]
    out: list[tuple[int, int]] = []
    for token in spec.split(","):
        token = token.strip()
        if re.fullmatch(r"\d{4}-\d{2}", token):
            y, m = token.split("-")
            out.append((int(y), int(m)))
        elif re.fullmatch(r"\d{1,2}-\d{1,2}", token):
            lo, hi = (int(x) for x in token.split("-"))
            out.extend((cfg.year, m) for m in range(lo, hi + 1))
        else:
            out.append((cfg.year, int(token)))
    for _, m in out:
        if not 1 <= m <= 12:
            raise ValueError(f"invalid month in --months {spec!r}")
    return sorted(set(out))
