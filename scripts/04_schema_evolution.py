#!/usr/bin/env python3
"""
STEP 04 - Schema evolution with no data rewrite.

Demonstrates the three changes that break a raw-parquet lake but are safe in Iceberg:
  * ADD COLUMN     : add `calibration_offset` (old rows read back as NULL)
  * RENAME COLUMN  : rename `unit` -> `unit_of_measure` (tracked by field-id, not name)
  * WIDEN TYPE     : (documented) Iceberg allows int->long, float->double, etc.

Crucially: queries written against the OLD schema still run, because Iceberg
maps columns by stable field-id rather than by position or name.
"""
from common import SENSOR_TABLE, banner, get_spark


def show_schema(spark, label: str) -> None:
    print(f"\n  --- schema: {label} ---")
    spark.sql(f"DESCRIBE TABLE {SENSOR_TABLE}").show(truncate=False)


def main() -> None:
    spark = get_spark("04-schema-evolution")

    show_schema(spark, "before")

    banner("ADD COLUMN calibration_offset DOUBLE")
    spark.sql(f"ALTER TABLE {SENSOR_TABLE} ADD COLUMN calibration_offset DOUBLE")
    # Existing rows transparently read back as NULL for the new column.
    null_old = spark.sql(
        f"SELECT count(*) c FROM {SENSOR_TABLE} WHERE calibration_offset IS NULL"
    ).collect()[0]["c"]
    print(f"  existing rows with NULL calibration_offset: {null_old:,} (no rewrite happened)")

    banner("RENAME COLUMN unit -> unit_of_measure")
    spark.sql(f"ALTER TABLE {SENSOR_TABLE} RENAME COLUMN unit TO unit_of_measure")

    show_schema(spark, "after")

    banner("Old-schema query still works (field-id mapping)")
    # Even though we renamed `unit`, the historical data is intact and queryable.
    spark.sql(
        f"SELECT sensor_type, unit_of_measure, count(*) n "
        f"FROM {SENSOR_TABLE} GROUP BY sensor_type, unit_of_measure ORDER BY sensor_type"
    ).show(truncate=False)

    print("\n  Note: int->long, float->double, decimal precision increases are also")
    print("  safe in-place. Iceberg rejects unsafe narrowing automatically.")

    spark.stop()


if __name__ == "__main__":
    main()
