#!/usr/bin/env python3
"""
Generate deterministic seed data for the Iceberg Lakehouse PoC.

Produces CSV files under ./data that the Spark jobs ingest:

  sensor_readings_seed.csv       -> initial clean telemetry (append + time travel + compaction)
  sensor_readings_bad_batch.csv  -> a corrupt batch used to demo rollback / time travel
  production_batches_seed.csv    -> initial production batches (MERGE target)
  production_batches_cdc.csv     -> CDC delta: new + updated + cancelled rows (MERGE source)

Run locally (no Spark needed):  python scripts/generate_seed_data.py
"""
from __future__ import annotations

import os
import random
from datetime import datetime, timedelta

import numpy as np
import pandas as pd

SEED = 42
random.seed(SEED)
np.random.seed(SEED)

HERE = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.path.normpath(os.path.join(HERE, "..", "data"))
os.makedirs(DATA_DIR, exist_ok=True)

# Real OCP industrial sites -> makes the internal pitch concrete.
PLANTS = ["Jorf_Lasfar", "Khouribga", "Safi", "Benguerir", "Youssoufia"]
SENSOR_TYPES = {
    "temperature": ("celsius", 60.0, 12.0),    # (unit, mean, std)
    "pressure": ("bar", 4.5, 0.8),
    "flow_rate": ("m3_h", 320.0, 40.0),
    "vibration": ("mm_s", 2.4, 0.6),
    "ph_level": ("pH", 6.8, 0.4),
}
PRODUCTS = ["DAP", "MAP", "TSP", "phosphoric_acid", "raw_phosphate"]

START = datetime(2025, 6, 1, 0, 0, 0)


def _equipment_id(plant: str, idx: int) -> str:
    return f"{plant[:3].upper()}-EQ-{idx:03d}"


def generate_sensor_readings(n_rows: int, start: datetime, corrupt: bool = False) -> pd.DataFrame:
    rows = []
    for i in range(n_rows):
        plant = random.choice(PLANTS)
        eq_idx = random.randint(1, 8)
        equipment_id = _equipment_id(plant, eq_idx)
        sensor_type = random.choice(list(SENSOR_TYPES.keys()))
        unit, mean, std = SENSOR_TYPES[sensor_type]

        if corrupt:
            # Bad batch: physically impossible values + null-ish quality.
            value = round(float(np.random.normal(mean, std)) * random.choice([50, -30, 999]), 3)
            quality_flag = "UNVALIDATED"
        else:
            value = round(float(np.random.normal(mean, std)), 3)
            quality_flag = random.choices(["GOOD", "SUSPECT"], weights=[0.95, 0.05])[0]

        reading_ts = start + timedelta(seconds=i * 7 + random.randint(0, 6))
        rows.append(
            {
                "reading_id": f"R-{int(start.timestamp())}-{i:07d}",
                "equipment_id": equipment_id,
                "plant": plant,
                "sensor_type": sensor_type,
                "value": value,
                "unit": unit,
                "quality_flag": quality_flag,
                "reading_ts": reading_ts.strftime("%Y-%m-%d %H:%M:%S"),
            }
        )
    return pd.DataFrame(rows)


def generate_production_batches() -> tuple[pd.DataFrame, pd.DataFrame]:
    """Returns (seed, cdc_delta). The CDC delta contains brand-new batches,
    updates to existing batches, and one cancellation (-> MERGE DELETE)."""
    seed_rows = []
    for i in range(1, 21):
        plant = random.choice(PLANTS)
        product = random.choice(PRODUCTS)
        started = START + timedelta(hours=i * 3)
        seed_rows.append(
            {
                "batch_id": f"B-{i:04d}",
                "plant": plant,
                "product": product,
                "status": "IN_PROGRESS",
                "quantity_tons": round(random.uniform(50, 500), 1),
                "started_at": started.strftime("%Y-%m-%d %H:%M:%S"),
                "updated_at": started.strftime("%Y-%m-%d %H:%M:%S"),
            }
        )
    seed = pd.DataFrame(seed_rows)

    cdc_rows = []
    # 1) Updates: first 5 batches move to COMPLETED with a refined quantity.
    for i in range(1, 6):
        base = seed.loc[seed.batch_id == f"B-{i:04d}"].iloc[0]
        upd_ts = datetime.strptime(base["started_at"], "%Y-%m-%d %H:%M:%S") + timedelta(hours=6)
        cdc_rows.append(
            {
                "batch_id": base["batch_id"],
                "plant": base["plant"],
                "product": base["product"],
                "status": "COMPLETED",
                "quantity_tons": round(base["quantity_tons"] * random.uniform(0.97, 1.03), 1),
                "started_at": base["started_at"],
                "updated_at": upd_ts.strftime("%Y-%m-%d %H:%M:%S"),
            }
        )
    # 2) Cancellation: batch B-0006 cancelled -> MERGE should DELETE it.
    base = seed.loc[seed.batch_id == "B-0006"].iloc[0]
    cdc_rows.append(
        {
            "batch_id": "B-0006",
            "plant": base["plant"],
            "product": base["product"],
            "status": "CANCELLED",
            "quantity_tons": base["quantity_tons"],
            "started_at": base["started_at"],
            "updated_at": (START + timedelta(days=2)).strftime("%Y-%m-%d %H:%M:%S"),
        }
    )
    # 3) New batches B-0021..B-0025 -> MERGE should INSERT.
    for i in range(21, 26):
        plant = random.choice(PLANTS)
        product = random.choice(PRODUCTS)
        started = START + timedelta(days=1, hours=i)
        cdc_rows.append(
            {
                "batch_id": f"B-{i:04d}",
                "plant": plant,
                "product": product,
                "status": "IN_PROGRESS",
                "quantity_tons": round(random.uniform(50, 500), 1),
                "started_at": started.strftime("%Y-%m-%d %H:%M:%S"),
                "updated_at": started.strftime("%Y-%m-%d %H:%M:%S"),
            }
        )
    cdc = pd.DataFrame(cdc_rows)
    return seed, cdc


def main() -> None:
    clean = generate_sensor_readings(50_000, START, corrupt=False)
    clean.to_csv(os.path.join(DATA_DIR, "sensor_readings_seed.csv"), index=False)

    bad_start = START + timedelta(days=3)
    bad = generate_sensor_readings(5_000, bad_start, corrupt=True)
    bad.to_csv(os.path.join(DATA_DIR, "sensor_readings_bad_batch.csv"), index=False)

    seed, cdc = generate_production_batches()
    seed.to_csv(os.path.join(DATA_DIR, "production_batches_seed.csv"), index=False)
    cdc.to_csv(os.path.join(DATA_DIR, "production_batches_cdc.csv"), index=False)

    print("Seed data written to", DATA_DIR)
    print(f"  sensor_readings_seed.csv       {len(clean):>7,} rows")
    print(f"  sensor_readings_bad_batch.csv  {len(bad):>7,} rows")
    print(f"  production_batches_seed.csv    {len(seed):>7,} rows")
    print(f"  production_batches_cdc.csv     {len(cdc):>7,} rows")


if __name__ == "__main__":
    main()
