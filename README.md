# Iceberg Lakehouse PoC — open table format on object storage

A self-contained proof of concept showing why **Apache Iceberg** turns a messy
"raw parquet on a bucket" data lake into a transactional, engine-neutral
**lakehouse** — demonstrated on **industrial production-sensor telemetry**
(modelled on OCP sites: Jorf Lasfar, Khouribga, Safi, Benguerir, Youssoufia).

Everything runs locally on Docker. No cloud account, no cost.

```
  Spark (writes)  ─┐
                   ├─► Iceberg tables ──► MinIO (S3-compatible object storage)
  PyIceberg+DuckDB ┘        ▲
   (reads, no Spark)        │
                       Nessie catalog  (git-like versioning of the data)
```

## Why this beats a raw-parquet lake

| Capability | Raw parquet on a bucket | Iceberg |
|---|---|---|
| A bad load can be undone | No — you restore from backup | **Yes** — rollback to a prior snapshot, instant, no rewrite |
| Update / delete individual rows | No — rewrite whole partitions by hand | **Yes** — single `MERGE` statement |
| Add / rename a column safely | Breaks readers, often needs a full rewrite | **Yes** — metadata-only, old queries keep working |
| Change partitioning later | Rewrite all history | **Yes** — partition evolution, history untouched |
| Read with a second engine | Re-export / hope schemas line up | **Yes** — Spark writes, DuckDB reads the *same* table |
| Atomic multi-file commits | No — readers see half-written data | **Yes** — snapshot isolation |
| Compaction / cleanup | Custom scripts | **Yes** — built-in maintenance procedures |
| Branch & validate before publish | Not possible | **Yes** — Nessie branches (write-audit-publish) |

## The eight things this PoC demonstrates

1. **Time travel + rollback** — ingest a corrupt batch, then recover the table to the
   last good snapshot with one call (`02_time_travel_rollback.py`).
2. **Row-level MERGE** — apply a CDC delta (updates + a delete + inserts) in one atomic
   statement (`03_merge_upserts.py`).
3. **Schema evolution** — add and rename columns with no data rewrite; old queries still
   run because Iceberg tracks columns by stable field-id (`04_schema_evolution.py`).
4. **Partition evolution** — change the partition spec going forward while existing data
   keeps its layout (`05_partition_evolution.py`).
5. **Table maintenance** — compaction, manifest rewrite, snapshot expiry, orphan-file
   cleanup (`06_maintenance.py`).
6. **Multi-engine / open** — Spark writes; **PyIceberg + DuckDB** read the exact same
   table with no Spark involved (`duckdb_read.py`).
7. **Snapshot isolation & history** — every write is an atomic snapshot, inspectable via
   the `.snapshots` / `.files` / `.partitions` metadata tables (used throughout).
8. **Git for data** — isolate work on a Nessie branch, validate, then merge to `main`;
   the write-audit-publish pattern with zero data copies (`07_nessie_branching.py`).

## Stack

| Component | Role | Version |
|---|---|---|
| MinIO | S3-compatible object storage | `2024-11-07` |
| Nessie | Versioned Iceberg catalog (+ Iceberg REST endpoint) | `0.99.0` |
| Apache Spark | Write + heavy transforms | `3.5.1` |
| Apache Iceberg | Open table format | `1.6.1` |
| PyIceberg + DuckDB | Second read engine (proves "open") | `0.7.1` / `1.1.3` |

The three Iceberg/Nessie jars are baked into the Spark image (`spark/Dockerfile`)
as a known-compatible set — bump them together if you upgrade.

## Quick start

# Build the Spark image + start MinIO, Nessie, Spark (first build pulls jars, ~3-5 min)
docker compose up -d --build

# Confirm 3 services are up (minio-init will show "Exited (0)" - that's correct, it's a one-shot)
docker compose ps

# Run the full demo
.\run_all.ps1

If PowerShell blocks the script, run it once as powershell -ExecutionPolicy Bypass -File .\run_all.ps1

or just run the steps manually — each is one line, e.g.:

powershelldocker compose exec -T spark /opt/spark/bin/spark-submit --master local[*] --conf spark.ui.showConsoleProgress=false --py-files /app/scripts/common.py /app/scripts/00_create_tables.py

Tear down with docker compose down, or docker compose down -v to wipe the MinIO volume for a clean re-run.

Inspect things while it runs:

* MinIO console — http://localhost:9001 (admin / password) — watch the parquet
  and `metadata/` files appear under the `warehouse` bucket.
* Nessie — http://localhost:19120 — browse commits and branches.

```

## Repository layout

```
iceberg-lakehouse-poc/
├── docker-compose.yml          MinIO + Nessie + Spark
├── Makefile                    one-liners for every step
├── run_all.sh                  full end-to-end demo
├── spark/Dockerfile            Spark + Iceberg/Nessie/AWS jars
├── data/                       generated seed CSVs
└── scripts/
    ├── common.py               shared Spark session (Nessie + MinIO wiring)
    ├── generate_seed_data.py   deterministic seed data
    ├── 00_create_tables.py
    ├── 01_ingest_seed.py
    ├── 02_time_travel_rollback.py
    ├── 03_merge_upserts.py
    ├── 04_schema_evolution.py
    ├── 05_partition_evolution.py
    ├── 06_maintenance.py
    ├── 07_nessie_branching.py
    └── duckdb_read.py           multi-engine read, no Spark
```

## Data model

**`prod.sensor_readings`** — high-volume telemetry fact, partitioned by
`days(reading_ts)` (later evolved to add `plant`). Drives time travel, partition
evolution, compaction, schema evolution.

**`prod.production_batches`** — batch dimension partitioned by `plant`, the
target for CDC `MERGE` (updates, deletes, inserts).

The seed generator (`generate_seed_data.py`) is deterministic (`seed=42`), so the
demo is reproducible. It produces 50k clean readings, a 5k corrupt batch (for the
rollback demo), 20 initial batches, and an 11-row CDC delta.

## Suggested 5-day build / presentation plan

* **Day 1–2** — stack up, tables created, seed ingested (steps 00–01).
* **Day 3** — time travel + rollback + MERGE (steps 02–03). These two land hardest
  in a demo; lead with them.
* **Day 4** — schema + partition evolution, multi-engine read (steps 04–05 + DuckDB).
* **Day 5** — maintenance + Nessie branching, plus this README / a short slide on the
  before/after table above (steps 06–07).

## Notes & caveats

* In-memory Nessie store and a single local Spark — sized for a demo, not production.
  For production you'd back Nessie with a database (RocksDB/JDBC), run Spark on a real
  cluster, and use real S3/GCS.
* The Nessie catalog's S3 settings (in `docker-compose.yml`) are pinned to Nessie
  `0.99.0` property names; if you change the Nessie version, re-check those keys.
* All credentials here are demo defaults (`admin` / `password`). Never reuse them.
```
