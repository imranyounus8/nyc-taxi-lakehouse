"""Show Delta history and time travel on gold/fact_trips; writes docs/time_travel.md."""

from __future__ import annotations

from pathlib import Path

from taxi_lakehouse.config import load_config
from taxi_lakehouse.spark_session import build_spark


def main() -> None:
    cfg = load_config()
    spark = build_spark(cfg, "time-travel")
    path = cfg.table("gold", "fact_trips")
    history = (
        spark.sql(f"DESCRIBE HISTORY delta.`{path}`")
        .selectExpr(
            "version",
            "date_format(timestamp, 'yyyy-MM-dd HH:mm:ss') AS timestamp",
            "operation",
            "operationParameters['predicate'] AS predicate",
            "operationMetrics['numSourceRows'] AS source_rows",
            "operationMetrics['numTargetRowsInserted'] AS inserted",
            "operationMetrics['numTargetRowsUpdated'] AS updated",
            "operationMetrics['numOutputRows'] AS output_rows",
        )
        .orderBy("version")
    )
    rows = history.collect()
    lines = [
        "```sql",
        "DESCRIBE HISTORY delta.`lakehouse/gold/fact_trips`;",
        "```",
        "",
        "| version | timestamp | operation | source_rows | inserted | updated | output_rows |",
        "|---|---|---|---|---|---|---|",
    ]
    lines += [
        f"| {r.version} | {r.timestamp} | {r.operation} | {r.source_rows or ''} | {r.inserted or ''} "
        f"| {r.updated or ''} | {r.output_rows or ''} |"
        for r in rows
    ]
    lines += [
        "",
        "```sql",
        "SELECT year, month, COUNT(*) FROM delta.`lakehouse/gold/fact_trips` VERSION AS OF <v>",
        "GROUP BY year, month;",
        "```",
        "",
        "| version | 2023-01 rows | 2023-02 rows | total |",
        "|---|---|---|---|",
    ]
    for r in rows:
        counts = {
            (c.year, c.month): c["n"]
            for c in spark.sql(
                f"SELECT year, month, COUNT(*) AS n FROM delta.`{path}` VERSION AS OF {r.version} GROUP BY year, month"
            ).collect()
        }
        jan, feb = counts.get((2023, 1), 0), counts.get((2023, 2), 0)
        lines.append(f"| {r.version} | {jan:,} | {feb:,} | {sum(counts.values()):,} |")
    out = Path(cfg.base_dir, "docs", "time_travel.md")
    out.write_text("\n".join(lines) + "\n")
    print(out.read_text())


if __name__ == "__main__":
    main()
