# Iceberg Lakehouse PoC -- convenience targets

.PHONY: help up down demo data logs ps clean reset \
        create ingest timetravel merge schema partition maintenance branch read

SUBMIT = docker compose exec -T spark /opt/spark/bin/spark-submit \
         --master local[*] --conf spark.ui.showConsoleProgress=false \
         --py-files /app/scripts/common.py

help:
	@echo "make up         - build + start MinIO, Nessie, Spark"
	@echo "make demo       - run the full end-to-end demo"
	@echo "make read       - multi-engine read (PyIceberg + DuckDB)"
	@echo "make down       - stop containers"
	@echo "make reset      - stop + wipe all data volumes"
	@echo "individual steps: create ingest timetravel merge schema partition maintenance branch"

up:
	docker compose up -d --build
	@echo "Waiting for services... MinIO console: http://localhost:9001  Nessie: http://localhost:19120"

down:
	docker compose down

reset:
	docker compose down -v

ps:
	docker compose ps

logs:
	docker compose logs -f --tail=100

data:
	python3 scripts/generate_seed_data.py

demo: data
	./run_all.sh

create:       ; $(SUBMIT) /app/scripts/00_create_tables.py
ingest:       ; $(SUBMIT) /app/scripts/01_ingest_seed.py
timetravel:   ; $(SUBMIT) /app/scripts/02_time_travel_rollback.py
merge:        ; $(SUBMIT) /app/scripts/03_merge_upserts.py
schema:       ; $(SUBMIT) /app/scripts/04_schema_evolution.py
partition:    ; $(SUBMIT) /app/scripts/05_partition_evolution.py
maintenance:  ; $(SUBMIT) /app/scripts/06_maintenance.py
branch:       ; $(SUBMIT) /app/scripts/07_nessie_branching.py
read:         ; docker compose exec -T spark python3 /app/scripts/duckdb_read.py
