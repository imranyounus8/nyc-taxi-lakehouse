from datetime import datetime

from pyspark.sql import Row

from taxi_lakehouse.bronze.ingest import TRIP_SCHEMA, add_metadata, normalize_schema


def test_normalize_schema_handles_drift(spark):
    # Feb-2023 style: int IDs, int64 passenger_count, capitalised Airport_fee, plus an unexpected column.
    df = spark.createDataFrame(
        [
            Row(
                vendorid=2,
                TPEP_PICKUP_DATETIME=datetime(2023, 2, 1, 8),
                passenger_count=1.0,
                RatecodeID=1.0,
                Airport_fee=1.25,
                surprise_col="x",
            )
        ]
    )
    out = normalize_schema(df)
    assert out.schema == TRIP_SCHEMA
    row = out.first()
    assert row.VendorID == 2
    assert row.passenger_count == 1 and isinstance(row.passenger_count, int)
    assert row.RatecodeID == 1
    assert row.airport_fee == 1.25
    assert row.tpep_dropoff_datetime is None  # missing column -> NULL
    assert "surprise_col" not in out.columns


def test_add_metadata_derives_partitions(spark):
    df = normalize_schema(spark.createDataFrame([Row(tpep_pickup_datetime=datetime(2023, 3, 31, 23, 59))]))
    row = add_metadata(df, "f.parquet", "b1").first()
    assert (row._source_file, row._batch_id, row.year, row.month) == ("f.parquet", "b1", 2023, 3)
    assert row._ingested_at is not None
