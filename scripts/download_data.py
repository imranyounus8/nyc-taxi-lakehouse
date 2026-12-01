"""Download NYC TLC yellow-taxi trip files and the taxi-zone lookup into data/raw/.

Usage:
    python scripts/download_data.py --year 2023 --months 1 2
    python scripts/download_data.py --year 2023 --months 1-12

Files that already exist are skipped, so the script is safe to re-run.
"""

from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path

import requests

TRIP_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{year}-{month:02d}.parquet"
ZONE_URL = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"
CHUNK = 1 << 20

log = logging.getLogger("download_data")


def parse_months(tokens: list[str]) -> list[int]:
    """Parse ``["1", "3-5"]`` into ``[1, 3, 4, 5]``."""
    months: set[int] = set()
    for token in tokens:
        for part in token.split(","):
            if "-" in part:
                lo, hi = (int(x) for x in part.split("-", 1))
                months.update(range(lo, hi + 1))
            elif part:
                months.add(int(part))
    bad = [m for m in months if not 1 <= m <= 12]
    if bad:
        raise ValueError(f"invalid month(s): {bad}")
    return sorted(months)


def download(url: str, dest: Path, timeout: int = 60) -> bool:
    """Stream ``url`` to ``dest`` atomically. Returns False if the file already existed."""
    if dest.exists() and dest.stat().st_size > 0:
        log.info("skip (exists): %s", dest.name)
        return False
    tmp = dest.with_suffix(dest.suffix + ".part")
    with requests.get(url, stream=True, timeout=timeout) as resp:
        resp.raise_for_status()
        with tmp.open("wb") as fh:
            for chunk in resp.iter_content(CHUNK):
                fh.write(chunk)
    tmp.rename(dest)
    log.info("downloaded %s (%.1f MB)", dest.name, dest.stat().st_size / 1e6)
    return True


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--year", type=int, default=2023)
    parser.add_argument("--months", nargs="+", default=["1-12"], help="e.g. 1 2 or 1-12")
    parser.add_argument("--out", type=Path, default=Path("data/raw"))
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    args.out.mkdir(parents=True, exist_ok=True)
    download(ZONE_URL, args.out / "taxi_zone_lookup.csv")
    for month in parse_months(args.months):
        url = TRIP_URL.format(year=args.year, month=month)
        download(url, args.out / Path(url).name)
    return 0


if __name__ == "__main__":
    sys.exit(main())
