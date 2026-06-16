#!/usr/bin/env python3
"""
STEP 00 - Create the namespace and the two Iceberg tables.

  prod.sensor_readings   : high-volume telemetry fact.
                           Partitioned by days(reading_ts) initially
                           (we evolve this later in step 05).
  prod.production_batches: batch dimension, MERGE/CDC target.

Re-runnable: tables are dropped and recreated.
"""
from common import CATALOG, DB, SENSOR_TABLE, BATCH_TABLE, banner, get_spark


def main() -> None:
    spark = get_spark("00-create-tables")

    banner("Creating namespace and tables")
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.{DB}")

    spark.sql(f"DROP TABLE IF EXISTS {SENSOR_TABLE}")
    spark.sql(
        f"""
        CREATE TABLE {SENSOR_TABLE} (
            reading_id    STRING,
            equipment_id  STRING,
            plant         STRING,
            sensor_type   STRING,
            value         DOUBLE,
            unit          STRING,
            quality_flag  STRING,
            reading_ts    TIMESTAMP
        )
        USING iceberg
        PARTITIONED BY (days(reading_ts))
        TBLPROPERTIES (
            'write.target-file-size-bytes' = '134217728',
            'write.parquet.compression-codec' = 'zstd',
            'format-version' = '2'
        )
        """
    )

    spark.sql(f"DROP TABLE IF EXISTS {BATCH_TABLE}")
    spark.sql(
        f"""
        CREATE TABLE {BATCH_TABLE} (
            batch_id       STRING,
            plant          STRING,
            product        STRING,
            status         STRING,
            quantity_tons  DOUBLE,
            started_at     TIMESTAMP,
            updated_at     TIMESTAMP
        )
        USING iceberg
        PARTITIONED BY (plant)
        TBLPROPERTIES ('format-version' = '2')
        """
    )

    print("\nTables created:")
    spark.sql(f"SHOW TABLES IN {CATALOG}.{DB}").show(truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()
