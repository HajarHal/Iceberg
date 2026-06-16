#!/usr/bin/env python3
"""
STEP 01 - Ingest the clean seed data.

Reads the generated CSVs from /data and appends them into the Iceberg tables.
The sensor data is written in a few separate appends so we get multiple
snapshots and several small files (sets up the time-travel and compaction demos).
"""
import os

from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from common import SENSOR_TABLE, BATCH_TABLE, banner, get_spark

DATA = os.environ.get("DATA_DIR", "/data")

SENSOR_SCHEMA = StructType(
    [
        StructField("reading_id", StringType()),
        StructField("equipment_id", StringType()),
        StructField("plant", StringType()),
        StructField("sensor_type", StringType()),
        StructField("value", DoubleType()),
        StructField("unit", StringType()),
        StructField("quality_flag", StringType()),
        StructField("reading_ts", TimestampType()),
    ]
)

BATCH_SCHEMA = StructType(
    [
        StructField("batch_id", StringType()),
        StructField("plant", StringType()),
        StructField("product", StringType()),
        StructField("status", StringType()),
        StructField("quantity_tons", DoubleType()),
        StructField("started_at", TimestampType()),
        StructField("updated_at", TimestampType()),
    ]
)


def main() -> None:
    spark = get_spark("01-ingest-seed")

    banner("Ingesting sensor_readings (3 appends -> 3 snapshots)")
    df = (
        spark.read.option("header", "true")
        .schema(SENSOR_SCHEMA)
        .csv(os.path.join(DATA, "sensor_readings_seed.csv"))
    )
    # Split into 3 chunks by a hash so each append creates a distinct snapshot
    # and several small files per partition (good compaction material).
    chunks = df.withColumn("_b", F.crc32("reading_id") % 3)
    for b in range(3):
        part = chunks.filter(F.col("_b") == b).drop("_b")
        part.writeTo(SENSOR_TABLE).append()
        print(f"  appended chunk {b}: {part.count():,} rows")

    total = spark.table(SENSOR_TABLE).count()
    print(f"  sensor_readings total: {total:,} rows")

    banner("Ingesting production_batches (initial load)")
    batches = (
        spark.read.option("header", "true")
        .schema(BATCH_SCHEMA)
        .csv(os.path.join(DATA, "production_batches_seed.csv"))
    )
    batches.writeTo(BATCH_TABLE).append()
    print(f"  production_batches: {spark.table(BATCH_TABLE).count():,} rows")

    banner("Snapshot history for sensor_readings")
    spark.sql(
        f"SELECT snapshot_id, committed_at, operation FROM {SENSOR_TABLE}.snapshots ORDER BY committed_at"
    ).show(truncate=False)

    spark.stop()


if __name__ == "__main__":
    main()
