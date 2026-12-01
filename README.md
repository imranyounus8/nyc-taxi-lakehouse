# NYC Taxi Trip Analytics Lakehouse

Batch ETL on NYC TLC yellow-taxi trips (2023) with **PySpark 3.5 + Delta Lake**, using a
bronze → silver → gold medallion architecture. The gold star schema and marts are loaded into **PostgreSQL 16**
and the whole thing is orchestrated with **Airflow 2**. It runs on an 8 GB laptop (2 GB Spark driver, one month at a time).

```mermaid
flowchart LR
  subgraph Airflow["Airflow DAG (@monthly, backfill 2023)"]
    direction LR
    D[download] --> B[bronze] --> S[silver] --> Q{DQ gate} --> G[gold] --> L[load_postgres]
  end
  TLC[(TLC Parquet + zone CSV)] --> BR[bronze/trips, zones<br/>canonical schema + lineage]
  BR --> SV[silver/trips<br/>silver/trips_rejected<br/>silver/dq_summary]
  SV --> GD[gold: dims + fact_trips<br/>5 Spark SQL marts]
  GD --> PG[(PostgreSQL<br/>analytics schema)]
```

```mermaid
erDiagram
  fact_trips }o--|| dim_date : date_key
  fact_trips }o--|| dim_zone : pu_zone_key
  fact_trips }o--|| dim_zone : do_zone_key
  fact_trips }o--|| dim_payment_type : payment_type_key
  fact_trips }o--|| dim_vendor : vendor_key
  fact_trips {
    char64 trip_id PK "sha256 of business key"
    int year "partition"
    int month "partition"
    double total_amount
    double trip_duration_min
  }
```

## What each layer does
| Layer | Code | Highlights |
|---|---|---|
| Bronze | `src/taxi_lakehouse/bronze/ingest.py` | Casts every month to one `StructType` (handles real drift: Jan has `airport_fee` and double IDs, Feb has `Airport_fee` and int IDs). Adds `_source_file`, `_ingested_at` and `_batch_id`, partitions by year/month, and uses `replaceWhere` on `_source_file` so re-ingesting is idempotent. |
| Silver | `silver/quality.py`, `silver/clean.py` | 8 named DQ rules. `rejection_reason` holds an array of every failed rule. Dedup on a composite key, derived columns, a per-month DQ summary table and JSON report, and a MERGE upsert. |
| Gold | `gold/*.py`, `sql/marts/*.sql` | Dimensions plus `fact_trips` (MERGE on `trip_id`). An explicit broadcast join to `dim_zone`. Marts use GROUPING SETS, ROLLUP, RANK/DENSE_RANK, window frames, LAG and CTEs. |
| Load | `load/postgres.py`, `sql/postgres/` | JDBC with batch size and parallelism from config. Dimensions are upserted via staging tables and `ON CONFLICT`, marts are truncated and appended, and the fact table is reloaded per month (delete then append). |
| Orchestration | `dags/taxi_pipeline_dag.py` | Monthly schedule with catchup, retries with exponential backoff, and a DQ gate driven by the `dq_max_rejection_rate` Variable. |

## Results measured so far (Jan + Feb 2023, from real runs)
| month | rows in | valid (written) | rejected | rejection rate |
|---|---|---|---|---|
| 2023-01 | 3,066,766 | 2,937,426 | 129,339 | 4.22 % |
| 2023-02 | 2,913,955 | 2,793,685 | 120,270 | 4.13 % |

- `fact_trips`: 5,731,111 rows. The `daily_revenue_rolling` mart has exactly 59 days, because stray off-month rows are rejected.
- Idempotency: re-running 2023-01 MERGEs 2,937,426 rows, inserting 0 and updating 2,937,426 (no duplicates).
- The benchmark tables are **not yet filled in**. Generate them with `make benchmark` (see below).

---

## Setup guide (laptop)

### 1. Prerequisites
- Python **3.11** (PySpark 3.5 does not support 3.13)
- Java **17** (`java -version`). On macOS: `brew install openjdk@17`. On Ubuntu: `sudo apt install openjdk-17-jdk`
- PostgreSQL 16 (local install or Docker) for the load step
- About 3 GB of free disk space for 2 months of data

### 2. Install
```bash
python3.11 -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate
pip install -e ".[dev]"
```
The first Spark start downloads the Delta and PostgreSQL JDBC jars from Maven (about 1 minute, once).

### 3. Download data (laptop mode = 2 months)
```bash
python scripts/download_data.py --year 2023 --months 1-2
```

### 4. Run the lakehouse (without Postgres first)
```bash
python -m taxi_lakehouse.jobs.run_pipeline --layer all --months 2023-01,2023-02 --skip-load
```
You can also run one layer at a time with `--layer bronze|silver|dq_check|gold|load`, or one month with `--months 2023-03`.
Memory can be changed without editing code: `SPARK_DRIVER_MEMORY=3g python -m ...`.

### 5. PostgreSQL load
```bash
docker run -d --name taxi-pg -p 5432:5432 -e POSTGRES_USER=taxi -e POSTGRES_PASSWORD=taxi -e POSTGRES_DB=taxi postgres:16
```
```bash
python -m taxi_lakehouse.jobs.run_pipeline --layer load --months 2023-01,2023-02
```
```bash
python scripts/postgres_report.py
```
The report step writes `docs/explain_analyze.md` (before and after indexes) and `docs/sample_queries.md`.
Connection settings come from env vars: `PG_HOST`, `PG_USER`, `PG_PASSWORD`, `PG_JDBC_URL`.

### 6. Tests and lint
```bash
pytest -q
```
```bash
ruff check src scripts tests dags
```

### 7. Benchmarks and Delta time travel
```bash
python scripts/benchmark.py --months 2023-01,2023-02 --repeats 2
```
```bash
python scripts/delta_time_travel_demo.py
```
These write `benchmarks/results.md` and `docs/time_travel.md`. Copy the numbers from there into this README.

### 8. Full stack with Docker (Airflow + Postgres)
Give Docker Desktop at least 5 GB of memory, then:
```bash
docker compose up -d --build
```
Open http://localhost:8080 (admin / admin) and unpause `nyc_taxi_lakehouse`. Airflow then backfills 2023 month by month.

### Full year
Download with `--months 1-12` and set `project.months: [1,2,...,12]` in `config.yaml`. Memory use stays flat because every layer processes one month at a time.

## What I'd do next
- Move storage to S3 and run on EMR or Databricks (only the config paths change)
- Great Expectations or Deequ for declarative DQ, with results published to a dashboard
- CDC or streaming ingestion with Structured Streaming and Delta Change Data Feed
- dbt on top of PostgreSQL for the SQL layer, and liquid clustering instead of ZORDER
