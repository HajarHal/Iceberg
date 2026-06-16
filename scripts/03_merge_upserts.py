#!/usr/bin/env python3
"""
STEP 03 - Row-level MERGE (upsert + delete)  -- the thing Hive tables can't do.

The CDC delta contains three kinds of change:
  * UPDATE : batches B-0001..B-0005 move to COMPLETED
  * DELETE : batch B-0006 is CANCELLED  -> removed from the table
  * INSERT : batches B-0021..B-0025 are new

A single MERGE statement applies all three, atomically.
"""
import os

from pyspark.sql.types import (
    DoubleType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from common import BATCH_TABLE, banner, get_spark

DATA = os.environ.get("DATA_DIR", "/data")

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


def snapshot(spark, label: str) -> None:
    print(f"\n  --- {label} ---")
    spark.sql(
        f"SELECT status, count(*) n, round(sum(quantity_tons),1) tons "
        f"FROM {BATCH_TABLE} GROUP BY status ORDER BY status"
    ).show(truncate=False)


def main() -> None:
    spark = get_spark("03-merge-upserts")

    banner("Before MERGE")
    print(f"  rows: {spark.table(BATCH_TABLE).count()}")
    snapshot(spark, "status breakdown before")

    cdc = (
        spark.read.option("header", "true")
        .schema(BATCH_SCHEMA)
        .csv(os.path.join(DATA, "production_batches_cdc.csv"))
    )
    cdc.createOrReplaceTempView("batch_updates")
    print("\n  CDC delta to apply:")
    cdc.select("batch_id", "status", "quantity_tons").orderBy("batch_id").show(truncate=False)

    banner("Applying MERGE (update + delete + insert in one statement)")
    spark.sql(
        f"""
        MERGE INTO {BATCH_TABLE} t
        USING batch_updates s
          ON t.batch_id = s.batch_id
        WHEN MATCHED AND s.status = 'CANCELLED' THEN DELETE
        WHEN MATCHED THEN UPDATE SET
            t.status = s.status,
            t.quantity_tons = s.quantity_tons,
            t.updated_at = s.updated_at
        WHEN NOT MATCHED THEN INSERT *
        """
    )

    banner("After MERGE")
    print(f"  rows: {spark.table(BATCH_TABLE).count()}")
    snapshot(spark, "status breakdown after")

    print("\n  B-0006 should be gone (deleted via CANCELLED):")
    spark.sql(f"SELECT * FROM {BATCH_TABLE} WHERE batch_id = 'B-0006'").show(truncate=False)

    spark.stop()


if __name__ == "__main__":
    main()
