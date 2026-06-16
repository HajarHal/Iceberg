# Iceberg PoC - Windows PowerShell version
# Run the full demo end-to-end

$ErrorActionPreference = "Stop"

$SUBMIT = @"
podman compose exec -T spark /opt/spark/bin/spark-submit `
  --master local[*] `
  --conf spark.ui.showConsoleProgress=false `
  --py-files /app/scripts/common.py
"@

function Step {
    param([string]$Message)
    Write-Host ""
    Write-Host ("=" * 80)
    Write-Host "# $Message"
    Write-Host ("=" * 80)
}

try {
    Step "Generating seed data (host -> ./data)"
    python scripts/generate_seed_data.py

    Step "00  Create tables"
    & podman compose exec -T spark /opt/spark/bin/spark-submit --master local[*] --conf spark.ui.showConsoleProgress=false --py-files /app/scripts/common.py /app/scripts/00_create_tables.py

    Step "01  Ingest seed data"
    & podman compose exec -T spark /opt/spark/bin/spark-submit --master local[*] --conf spark.ui.showConsoleProgress=false --py-files /app/scripts/common.py /app/scripts/01_ingest_seed.py

    Step "02  Time travel + rollback"
    & podman compose exec -T spark /opt/spark/bin/spark-submit --master local[*] --conf spark.ui.showConsoleProgress=false --py-files /app/scripts/common.py /app/scripts/02_time_travel_rollback.py

    Step "03  MERGE upserts + deletes (CDC)"
    & podman compose exec -T spark /opt/spark/bin/spark-submit --master local[*] --conf spark.ui.showConsoleProgress=false --py-files /app/scripts/common.py /app/scripts/03_merge_upserts.py

    Step "04  Schema evolution"
    & podman compose exec -T spark /opt/spark/bin/spark-submit --master local[*] --conf spark.ui.showConsoleProgress=false --py-files /app/scripts/common.py /app/scripts/04_schema_evolution.py

    Step "05  Partition evolution"
    & podman compose exec -T spark /opt/spark/bin/spark-submit --master local[*] --conf spark.ui.showConsoleProgress=false --py-files /app/scripts/common.py /app/scripts/05_partition_evolution.py

    Step "06  Table maintenance (compaction / expiry / orphans)"
    & podman compose exec -T spark /opt/spark/bin/spark-submit --master local[*] --conf spark.ui.showConsoleProgress=false --py-files /app/scripts/common.py /app/scripts/06_maintenance.py

    Step "07  Nessie branching (git for data)"
    & podman compose exec -T spark /opt/spark/bin/spark-submit --master local[*] --conf spark.ui.showConsoleProgress=false --py-files /app/scripts/common.py /app/scripts/07_nessie_branching.py

    Step "Multi-engine read: PyIceberg + DuckDB (no Spark)"
    & podman compose exec -T spark python3 /app/scripts/duckdb_read.py

    Write-Host ""
    Write-Host "Done. All Iceberg superpowers demonstrated on one open table."
}
catch {
    Write-Host "Error: $_" -ForegroundColor Red
    exit 1
}
