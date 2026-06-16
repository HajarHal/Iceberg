#!/usr/bin/env python3
"""
STEP 05 - Partition evolution with no history rewrite.

The table started partitioned by days(reading_ts). As data grows we decide to
also bucket by plant to spread writes. Iceberg lets us change the partition spec
going forward while OLD data keeps its old layout -- queries still work because
Iceberg tracks the spec per data file.

  * ADD PARTITION FIELD plant            (new files also partition by plant)
  * write new data under the new spec
  * old + new partitions queried seamlessly together
"""
from pyspark.sql import functions as F

from common import SENSOR_TABLE, banner, get_spark


def show_specs(spark) -> None:
    print("\n  partitions currently present:")
    spark.sql(
        f"SELECT partition, record_count, file_count FROM {SENSOR_TABLE}.partitions "
        f"ORDER BY record_count DESC"
    ).show(10, truncate=False)


def main() -> None:
    spark = get_spark("05-partition-evolution")

    banner("Current partition spec (days(reading_ts))")
    spark.sql(f"DESCRIBE TABLE EXTENDED {SENSOR_TABLE}").filter(
        F.col("col_name").contains("Part")
    ).show(truncate=False)
    show_specs(spark)

    banner("Evolve spec: ADD PARTITION FIELD plant")
    spark.sql(f"ALTER TABLE {SENSOR_TABLE} ADD PARTITION FIELD plant")
    print("  new spec applies to FUTURE writes only; existing files untouched.")

    banner("Write new data under the evolved spec")
    # Synthesize a small new day of data so we can see plant-level partitioning kick in.
    new_day = (
        spark.table(SENSOR_TABLE)
        .limit(2000)
        .withColumn("reading_ts", F.col("reading_ts") + F.expr("INTERVAL 10 DAYS"))
        .withColumn("reading_id", F.concat(F.lit("R-evo-"), F.monotonically_increasing_id()))
    )
    new_day.writeTo(SENSOR_TABLE).append()
    show_specs(spark)

    banner("Query spans both partition layouts transparently")
    spark.sql(
        f"SELECT plant, count(*) n FROM {SENSOR_TABLE} GROUP BY plant ORDER BY plant"
    ).show(truncate=False)

    spark.stop()


if __name__ == "__main__":
    main()
