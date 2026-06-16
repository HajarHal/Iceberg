#!/usr/bin/env python3
"""
Shared helpers for all Spark jobs in the PoC.

The Spark session is wired to:
  * an Iceberg catalog named `nessie` backed by a Nessie server (git-like versioning)
  * MinIO (S3-compatible object storage) via Iceberg's S3FileIO

All connection details come from environment variables so the same code runs
inside docker-compose and on a laptop. Defaults match docker-compose.yml.
"""
from __future__ import annotations

import os

from pyspark.sql import SparkSession

CATALOG = "nessie"
DB = "prod"
SENSOR_TABLE = f"{CATALOG}.{DB}.sensor_readings"
BATCH_TABLE = f"{CATALOG}.{DB}.production_batches"


def env(key: str, default: str) -> str:
    return os.environ.get(key, default)


def get_spark(app_name: str = "iceberg-poc") -> SparkSession:
    nessie_uri = env("NESSIE_URI", "http://nessie:19120/api/v2")
    warehouse = env("WAREHOUSE", "s3://warehouse/")
    s3_endpoint = env("S3_ENDPOINT", "http://minio:9000")
    s3_key = env("AWS_ACCESS_KEY_ID", "admin")
    s3_secret = env("AWS_SECRET_ACCESS_KEY", "password")
    ref = env("NESSIE_REF", "main")

    builder = (
        SparkSession.builder.appName(app_name)
        # --- Iceberg + Nessie SQL extensions ---
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions,"
            "org.projectnessie.spark.extensions.NessieSparkSessionExtensions",
        )
        # --- Catalog `nessie` backed by the Nessie server ---
        .config(f"spark.sql.catalog.{CATALOG}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{CATALOG}.catalog-impl", "org.apache.iceberg.nessie.NessieCatalog")
        .config(f"spark.sql.catalog.{CATALOG}.uri", nessie_uri)
        .config(f"spark.sql.catalog.{CATALOG}.ref", ref)
        .config(f"spark.sql.catalog.{CATALOG}.warehouse", warehouse)
        .config(f"spark.sql.catalog.{CATALOG}.cache-enabled", "false")
        # --- Object storage (MinIO) via Iceberg S3FileIO ---
        .config(f"spark.sql.catalog.{CATALOG}.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        .config(f"spark.sql.catalog.{CATALOG}.s3.endpoint", s3_endpoint)
        .config(f"spark.sql.catalog.{CATALOG}.s3.path-style-access", "true")
        .config(f"spark.sql.catalog.{CATALOG}.s3.access-key-id", s3_key)
        .config(f"spark.sql.catalog.{CATALOG}.s3.secret-access-key", s3_secret)
        # make `nessie` the default catalog so unqualified names resolve there
        .config("spark.sql.defaultCatalog", CATALOG)
    )
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def banner(title: str) -> None:
    line = "=" * 78
    print(f"\n{line}\n  {title}\n{line}")
