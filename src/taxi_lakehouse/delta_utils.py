"""Small Delta Lake write helpers shared by silver and gold."""

from __future__ import annotations

from pyspark.sql import DataFrame

PARTITIONS = ["year", "month"]


def overwrite_partition(df: DataFrame, path: str, year: int, month: int) -> None:
    """Atomically replace one year/month partition (idempotent re-runs)."""
    (
        df.write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", f"year = {year} AND month = {month}")
        .partitionBy(*PARTITIONS)
        .save(path)
    )
