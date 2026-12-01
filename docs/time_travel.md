```sql
DESCRIBE HISTORY delta.`lakehouse/gold/fact_trips`;
```

| version | timestamp | operation | source_rows | inserted | updated | output_rows |
|---|---|---|---|---|---|---|
| 0 | 2026-12-01 12:13:14 | WRITE |  |  |  | 2937426 |
| 1 | 2026-12-01 12:13:39 | MERGE | 2793685 | 2793685 | 0 | 2793685 |
| 2 | 2026-12-01 12:16:55 | MERGE | 2937426 | 0 | 2937426 | 2937426 |

```sql
SELECT year, month, COUNT(*) FROM delta.`lakehouse/gold/fact_trips` VERSION AS OF <v>
GROUP BY year, month;
```

| version | 2023-01 rows | 2023-02 rows | total |
|---|---|---|---|
| 0 | 2,937,426 | 0 | 2,937,426 |
| 1 | 2,937,426 | 2,793,685 | 5,731,111 |
| 2 | 2,937,426 | 2,793,685 | 5,731,111 |
