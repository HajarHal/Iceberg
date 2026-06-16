#!/usr/bin/env python3
"""
STEP 02 - Time travel + rollback  (the "lean-in" demo).

Story:
  1. Capture the current good snapshot id.
  2. Ingest a CORRUPT batch (impossible sensor values) -> new snapshot.
  3. Show the table is now polluted.
  4. Query the table AS OF the good snapshot -> clean data reappears (time travel).
  5. rollback_to_snapshot -> the live table is restored, no data rewrite.

This is the headline feature: a bad load is fully recoverable.
"""
import os

from pyspark.sql.types import (
    DoubleType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from common import SENSOR_TABLE, CATALOG, DB, banner, get_spark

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


def current_snapshot(spark) -> int:
    row = spark.sql(
        f"SELECT snapshot_id FROM {SENSOR_TABLE}.snapshots ORDER BY committed_at DESC LIMIT 1"
    ).collect()[0]
    return row["snapshot_id"]


def main() -> None:
    spark = get_spark("02-time-travel")

    banner("1) Good snapshot before the bad load")
    good_snapshot = current_snapshot(spark)
    good_count = spark.table(SENSOR_TABLE).count()
    good_max = spark.sql(f"SELECT max(abs(value)) m FROM {SENSOR_TABLE}").collect()[0]["m"]
    print(f"  good snapshot_id = {good_snapshot}")
    print(f"  rows = {good_count:,} | max |value| = {good_max:,.2f}")

    banner("2) Ingest a CORRUPT batch (simulating a broken upstream feed)")
    bad = (
        spark.read.option("header", "true")
        .schema(SENSOR_SCHEMA)
        .csv(os.path.join(DATA, "sensor_readings_bad_batch.csv"))
    )
    bad.writeTo(SENSOR_TABLE).append()
    bad_snapshot = current_snapshot(spark)
    polluted_count = spark.table(SENSOR_TABLE).count()
    polluted_max = spark.sql(f"SELECT max(abs(value)) m FROM {SENSOR_TABLE}").collect()[0]["m"]
    print(f"  bad snapshot_id  = {bad_snapshot}")
    print(f"  rows = {polluted_count:,} | max |value| = {polluted_max:,.2f}  <-- polluted")

    banner("3) Time travel: query the table AS OF the good snapshot")
    tt_count = spark.sql(
        f"SELECT count(*) c FROM {SENSOR_TABLE} VERSION AS OF {good_snapshot}"
    ).collect()[0]["c"]
    tt_max = spark.sql(
        f"SELECT max(abs(value)) m FROM {SENSOR_TABLE} VERSION AS OF {good_snapshot}"
    ).collect()[0]["m"]
    print(f"  AS OF {good_snapshot}: rows = {tt_count:,} | max |value| = {tt_max:,.2f}  <-- clean")

    banner("4) Rollback the live table to the good snapshot")
    spark.sql(
        f"CALL {CATALOG}.system.rollback_to_snapshot('{DB}.sensor_readings', {good_snapshot})"
    )
    restored_count = spark.table(SENSOR_TABLE).count()
    restored_max = spark.sql(f"SELECT max(abs(value)) m FROM {SENSOR_TABLE}").collect()[0]["m"]
    print(f"  after rollback: rows = {restored_count:,} | max |value| = {restored_max:,.2f}")
    assert restored_count == good_count, "rollback did not restore the original row count"
    print("  OK - live table restored to the clean state with zero data rewrite.")

    spark.stop()


if __name__ == "__main__":
    main()
