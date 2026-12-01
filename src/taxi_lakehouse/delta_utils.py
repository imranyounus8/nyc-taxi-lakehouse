"""Small Delta Lake write helpers shared by silver and gold."""

from __future__ import annotations

from pyspark.sql import DataFrame

PARTITIONS = ["year", "month"]


def overwrite_partition(df: DataFrame, path: str, year: int, month: int, merge_schema: bool = False) -> None:
    """Atomically replace one year/month partition (idempotent re-runs).

    ``merge_schema`` allows additive column evolution (used by the DQ summary table)."""
    (
        df.write.format("delta")
        .option("mergeSchema", str(merge_schema).lower())
        .mode("overwrite")
        .option("replaceWhere", f"year = {year} AND month = {month}")
        .partitionBy(*PARTITIONS)
        .save(path)
    )


def merge_upsert(df: DataFrame, path: str, keys: list[str], year: int, month: int) -> dict[str, int]:
    """Idempotent upsert of one month into a year/month-partitioned Delta table.

    * Keys are compared NULL-safely (``<=>``) so rows with a NULL key column still match on re-runs.
    * The literal ``year``/``month`` predicates on the target let Delta prune the MERGE to a single
      partition instead of scanning (and rewriting) the whole table.
    * Matched rows are updated (late or corrected re-deliveries win), new rows are inserted.
    """
    from delta.tables import DeltaTable

    spark = df.sparkSession
    if not DeltaTable.isDeltaTable(spark, path):
        df.write.format("delta").partitionBy(*PARTITIONS).save(path)
        metrics = DeltaTable.forPath(spark, path).history(1).first()["operationMetrics"]
        return {
            "rows_source": int(metrics["numOutputRows"]),
            "rows_inserted": int(metrics["numOutputRows"]),
            "rows_updated": 0,
        }
    condition = " AND ".join([f"t.year = {year}", f"t.month = {month}"] + [f"t.`{k}` <=> s.`{k}`" for k in keys])
    (
        DeltaTable.forPath(spark, path)
        .alias("t")
        .merge(df.alias("s"), condition)
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )
    metrics = DeltaTable.forPath(spark, path).history(1).first()["operationMetrics"]
    return {
        "rows_source": int(metrics.get("numSourceRows", 0)),
        "rows_inserted": int(metrics.get("numTargetRowsInserted", 0)),
        "rows_updated": int(metrics.get("numTargetRowsUpdated", 0)),
    }
