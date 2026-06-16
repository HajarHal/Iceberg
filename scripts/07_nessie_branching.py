#!/usr/bin/env python3
"""
STEP 07 - Nessie branching: "git for data"  (the stretch wow).

Workflow:
  1. Create an isolated `etl_audit` branch from main.
  2. Ingest + transform on that branch -- main is completely unaffected.
  3. Validate on the branch (data-quality gate).
  4. Only if valid, MERGE the branch into main (atomic publish).

This is exactly the WAP (write-audit-publish) pattern, with zero copies of data.
"""
from pyspark.sql import functions as F

from common import SENSOR_TABLE, CATALOG, banner, get_spark


def count_on_ref(spark, ref: str) -> int:
    spark.sql(f"USE REFERENCE {ref} IN {CATALOG}")
    return spark.table(SENSOR_TABLE).count()


def main() -> None:
    spark = get_spark("07-nessie-branching")

    banner("Branches before")
    spark.sql(f"LIST REFERENCES IN {CATALOG}").show(truncate=False)

    main_before = count_on_ref(spark, "main")
    print(f"  rows on main: {main_before:,}")

    banner("1) Create isolated branch etl_audit FROM main")
    spark.sql(f"CREATE BRANCH IF NOT EXISTS etl_audit IN {CATALOG} FROM main")
    spark.sql(f"USE REFERENCE etl_audit IN {CATALOG}")

    banner("2) Ingest on the branch (main stays frozen)")
    staged = (
        spark.table(SENSOR_TABLE)
        .limit(3000)
        .withColumn("reading_id", F.concat(F.lit("R-staged-"), F.monotonically_increasing_id()))
        .withColumn("quality_flag", F.lit("STAGED"))
    )
    staged.writeTo(SENSOR_TABLE).append()
    branch_count = spark.table(SENSOR_TABLE).count()
    print(f"  rows on etl_audit: {branch_count:,}")
    print(f"  rows on main (unchanged): {count_on_ref(spark, 'main'):,}")

    banner("3) Validate on the branch BEFORE publishing")
    spark.sql(f"USE REFERENCE etl_audit IN {CATALOG}")
    bad = spark.sql(
        f"SELECT count(*) c FROM {SENSOR_TABLE} WHERE value IS NULL OR sensor_type IS NULL"
    ).collect()[0]["c"]
    print(f"  rows failing quality gate: {bad}")
    valid = bad == 0
    print(f"  branch is {'VALID -> safe to publish' if valid else 'INVALID -> will NOT publish'}")

    banner("4) Publish: MERGE etl_audit INTO main (only if valid)")
    if valid:
        spark.sql(f"MERGE BRANCH etl_audit INTO main IN {CATALOG}")
        print(f"  rows on main after publish: {count_on_ref(spark, 'main'):,}")
    else:
        print("  skipped publish; main untouched.")

    # Clean up the branch and return to main.
    spark.sql(f"USE REFERENCE main IN {CATALOG}")
    spark.sql(f"DROP BRANCH IF EXISTS etl_audit IN {CATALOG}")
    banner("Branches after")
    spark.sql(f"LIST REFERENCES IN {CATALOG}").show(truncate=False)

    spark.stop()


if __name__ == "__main__":
    main()
