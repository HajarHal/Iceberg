#!/usr/bin/env bash
# Run the full Iceberg PoC end-to-end inside the running `spark` container.
# Usage:  ./run_all.sh           (assumes `docker compose up -d --build` already ran)
set -euo pipefail

SUBMIT="podman compose exec -T spark /opt/spark/bin/spark-submit \
  --master local[*] \
  --conf spark.ui.showConsoleProgress=false \
  --py-files /app/scripts/common.py"

step () {
  echo ""
  echo "################################################################################"
  echo "#  $1"
  echo "################################################################################"
}

step "Generating seed data (host -> ./data)"
python3 scripts/generate_seed_data.py

step "00  Create tables"
$SUBMIT /app/scripts/00_create_tables.py

step "01  Ingest seed data"
$SUBMIT /app/scripts/01_ingest_seed.py

step "02  Time travel + rollback"
$SUBMIT /app/scripts/02_time_travel_rollback.py

step "03  MERGE upserts + deletes (CDC)"
$SUBMIT /app/scripts/03_merge_upserts.py

step "04  Schema evolution"
$SUBMIT /app/scripts/04_schema_evolution.py

step "05  Partition evolution"
$SUBMIT /app/scripts/05_partition_evolution.py

step "06  Table maintenance (compaction / expiry / orphans)"
$SUBMIT /app/scripts/06_maintenance.py

step "07  Nessie branching (git for data)"
$SUBMIT /app/scripts/07_nessie_branching.py

step "Multi-engine read: PyIceberg + DuckDB (no Spark)"
podman compose exec -T spark python3 /app/scripts/duckdb_read.py

echo ""
echo "Done. All Iceberg superpowers demonstrated on one open table."
