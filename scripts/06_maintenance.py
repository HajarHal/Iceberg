#!/usr/bin/env python3
"""
STEP 06 - Table maintenance (the "we understand prod ops" demo).

Iceberg ships maintenance as callable procedures:
  * rewrite_data_files   : compact many small files into right-sized ones
  * rewrite_manifests    : keep manifest metadata tidy
  * expire_snapshots     : drop old snapshots + their now-unreferenced files
  * remove_orphan_files  : delete files no snapshot references (failed writes etc.)

We print file counts before/after compaction so the win is visible.
"""
from common import SENSOR_TABLE, CATALOG, DB, banner, get_spark

TBL = f"{DB}.sensor_readings"


def file_count(spark) -> int:
    return spark.sql(f"SELECT count(*) c FROM {SENSOR_TABLE}.files").collect()[0]["c"]


def snapshot_count(spark) -> int:
    return spark.sql(f"SELECT count(*) c FROM {SENSOR_TABLE}.snapshots").collect()[0]["c"]


def main() -> None:
    spark = get_spark("06-maintenance")

    banner("Before maintenance")
    print(f"  data files : {file_count(spark):,}")
    print(f"  snapshots  : {snapshot_count(spark):,}")

    banner("Compact small files: rewrite_data_files")
    res = spark.sql(
        f"CALL {CATALOG}.system.rewrite_data_files("
        f"  table => '{TBL}',"
        f"  options => map('min-input-files','2','target-file-size-bytes','134217728')"
        f")"
    )
    res.show(truncate=False)
    print(f"  data files after compaction: {file_count(spark):,}")

    banner("Tidy manifests: rewrite_manifests")
    spark.sql(f"CALL {CATALOG}.system.rewrite_manifests('{TBL}')").show(truncate=False)

    banner("Expire old snapshots (retain last 2)")
    spark.sql(
        f"CALL {CATALOG}.system.expire_snapshots("
        f"  table => '{TBL}',"
        f"  retain_last => 2"
        f")"
    ).show(truncate=False)
    print(f"  snapshots after expiry: {snapshot_count(spark):,}")

    banner("Remove orphan files (older_than now)")
    spark.sql(
        f"CALL {CATALOG}.system.remove_orphan_files("
        f"  table => '{TBL}',"
        f"  older_than => TIMESTAMP '{ '2099-01-01 00:00:00' }'"
        f")"
    ).show(truncate=False)

    spark.stop()


if __name__ == "__main__":
    main()
