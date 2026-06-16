#!/usr/bin/env python3
"""
MULTI-ENGINE READ - prove the table is truly open.

Spark WROTE the data. Here a completely different engine stack reads the exact
same Iceberg table with no Spark involved:

    PyIceberg  -> connects to Nessie's Iceberg REST catalog endpoint
    DuckDB     -> runs analytical SQL over the Arrow data PyIceberg hands back

No proprietary format, no re-export, no copy. That is the whole point of an
open table format: any engine, same table, same metadata.

Run:  python scripts/duckdb_read.py   (pip install pyiceberg duckdb pyarrow)
"""
import os

import duckdb
from pyiceberg.catalog.rest import RestCatalog

# Nessie exposes an Iceberg REST catalog at /iceberg/<ref>.
NESSIE_REST = os.environ.get("NESSIE_REST_URI", "http://localhost:19120/iceberg/main")
S3_ENDPOINT = os.environ.get("S3_ENDPOINT_EXTERNAL", "http://localhost:9000")
S3_KEY = os.environ.get("AWS_ACCESS_KEY_ID", "admin")
S3_SECRET = os.environ.get("AWS_SECRET_ACCESS_KEY", "password")


def main() -> None:
    catalog = RestCatalog(
        name="nessie",
        **{
            "uri": NESSIE_REST,
            "s3.endpoint": S3_ENDPOINT,
            "s3.access-key-id": S3_KEY,
            "s3.secret-access-key": S3_SECRET,
            "s3.path-style-access": "true",
        },
    )

    print("Namespaces visible to PyIceberg:", catalog.list_namespaces())
    print("Tables in 'prod':", catalog.list_tables("prod"))

    table = catalog.load_table("prod.sensor_readings")
    print("\nCurrent schema (read via PyIceberg, written by Spark):")
    print(table.schema())

    # Hand the scan to DuckDB as Arrow -- zero-copy, no Spark.
    arrow_table = table.scan().to_arrow()
    con = duckdb.connect()
    con.register("sensor_readings", arrow_table)

    print("\n[DuckDB] rows:", con.execute("SELECT count(*) FROM sensor_readings").fetchone()[0])

    print("\n[DuckDB] avg value by plant + sensor_type:")
    rows = con.execute(
        """
        SELECT plant, sensor_type,
               round(avg(value), 2) AS avg_value,
               count(*)             AS n
        FROM sensor_readings
        GROUP BY plant, sensor_type
        ORDER BY plant, sensor_type
        LIMIT 15
        """
    ).fetchall()
    for r in rows:
        print(f"  {r[0]:<14} {r[1]:<12} avg={r[2]:>10}  n={r[3]:>6,}")

    print("\nSame bytes on MinIO, two engines (Spark write / DuckDB read). That's 'open'.")


if __name__ == "__main__":
    main()
