"""
scripts/synthetic_data.py
──────────────────────────
Generates a synthetic extreme-event dataset and loads it to BigQuery.

This is your original data contribution — no other student will have
the same synthetic dataset. It serves three purposes:

  1. Academic originality (required by assignment)
  2. Controlled testing (inject known anomalies to verify your pipeline)
  3. Benchmarking (compare ML model behaviour on real vs synthetic data)

What it generates:
  • Simulated precipitation events over a spatial grid
  • Controlled anomaly injections (flash flood precursors)
  • Physics-inspired temperature gradients

Usage:
    python scripts/synthetic_data.py
    python scripts/synthetic_data.py --rows 5000 --seed 42
"""

import argparse
import random
import math
import json
from datetime import datetime, timedelta, timezone
from google.cloud import bigquery

import config.settings as cfg
from utils.logger import log, console


def generate_grid_points(
    bbox: list[float],
    grid_size: int = 10,
) -> list[tuple[float, float]]:
    """Creates a regular grid of lon/lat points within bbox."""
    min_lon, min_lat, max_lon, max_lat = bbox
    lon_step = (max_lon - min_lon) / grid_size
    lat_step = (max_lat - min_lat) / grid_size

    points = []
    for i in range(grid_size):
        for j in range(grid_size):
            lon = min_lon + (i + 0.5) * lon_step
            lat = min_lat + (j + 0.5) * lat_step
            points.append((round(lon, 5), round(lat, 5)))
    return points


def physics_temperature(lat: float, day_of_year: int, altitude_m: float = 650.0) -> float:
    """
    Simplified physics-inspired surface temperature model.
    Based on latitude, season, and elevation lapse rate.
    """
    seasonal_offset = 10 * math.cos(2 * math.pi * (day_of_year - 172) / 365)
    latitude_factor = 25 - abs(lat - 40) * 0.6
    altitude_lapse  = altitude_m * -0.0065  # Standard atmosphere lapse rate
    noise           = random.gauss(0, 1.5)
    return round(latitude_factor + seasonal_offset + altitude_lapse + noise, 2)


def is_anomaly(precipitation_mm: float, soil_moisture: float) -> bool:
    """Simple rule-based anomaly detector for synthetic labelling."""
    return precipitation_mm > 30 and soil_moisture > 0.70


def generate_synthetic_row(
    event_id: str,
    lon: float,
    lat: float,
    timestamp: datetime,
    inject_anomaly: bool = False,
) -> dict:
    """Generates one synthetic observation row."""

    day_of_year = timestamp.timetuple().tm_yday

    # Base meteorological values
    base_precip = random.expovariate(1 / 5)  # Most days: low precip
    base_soil   = random.uniform(0.2, 0.6)

    if inject_anomaly:
        # Inject an extreme event signature
        base_precip += random.uniform(30, 80)
        base_soil    = min(1.0, base_soil + random.uniform(0.3, 0.45))

    precipitation_mm = round(base_precip, 3)
    soil_moisture    = round(base_soil, 4)
    temperature_c    = physics_temperature(lat, day_of_year)
    anomaly_flag     = is_anomaly(precipitation_mm, soil_moisture)

    # Point geometry as GeoJSON
    geometry = json.dumps({
        "type": "Point",
        "coordinates": [lon, lat],
    })

    return {
        "event_id":         event_id,
        "agency":           "synthetic",
        "datetime":         timestamp.isoformat(),
        "geometry":         geometry,
        "latitude":         lat,
        "longitude":        lon,
        "precipitation_mm": precipitation_mm,
        "soil_moisture":    soil_moisture,
        "temperature_c":    temperature_c,
        "anomaly_flag":     anomaly_flag,
        "anomaly_type":     "flash_flood_precursor" if anomaly_flag else None,
        "data_version":     "v1.0-synthetic",
        "generated_at":     datetime.now(timezone.utc).isoformat(),
    }


SYNTHETIC_SCHEMA = [
    bigquery.SchemaField("event_id",         "STRING"),
    bigquery.SchemaField("agency",           "STRING"),
    bigquery.SchemaField("datetime",         "TIMESTAMP"),
    bigquery.SchemaField("geometry",         "GEOGRAPHY"),
    bigquery.SchemaField("latitude",         "FLOAT64"),
    bigquery.SchemaField("longitude",        "FLOAT64"),
    bigquery.SchemaField("precipitation_mm", "FLOAT64"),
    bigquery.SchemaField("soil_moisture",    "FLOAT64"),
    bigquery.SchemaField("temperature_c",    "FLOAT64"),
    bigquery.SchemaField("anomaly_flag",     "BOOL"),
    bigquery.SchemaField("anomaly_type",     "STRING"),
    bigquery.SchemaField("data_version",     "STRING"),
    bigquery.SchemaField("generated_at",     "TIMESTAMP"),
]


def ensure_synthetic_table(client: bigquery.Client) -> None:
    """Creates the synthetic table in the warehouse dataset if not exists."""
    table_id = f"{cfg.WAREHOUSE_DATASET}.synthetic_extreme_events"
    table = bigquery.Table(table_id, schema=SYNTHETIC_SCHEMA)
    table.time_partitioning = bigquery.TimePartitioning(field="datetime")
    table.clustering_fields = ["anomaly_flag", "geometry"]
    table.description = (
        "Synthetic extreme-event observations for benchmarking and testing. "
        "Physics-inspired precipitation and temperature model. "
        "Anomalies injected at controlled rate (~10%)."
    )
    client.create_table(table, exists_ok=True)
    log.info(f"  ✅ Synthetic table ready: {table_id}")
    return table_id


def generate_dataset(
    n_rows: int,
    bbox: list[float],
    seed: int,
    anomaly_rate: float = 0.10,
) -> list[dict]:
    """Generates n_rows of synthetic observations."""
    random.seed(seed)
    grid = generate_grid_points(bbox, grid_size=15)

    start_dt = datetime(2024, 1, 1, tzinfo=timezone.utc)
    rows = []

    for i in range(n_rows):
        lon, lat = random.choice(grid)
        timestamp = start_dt + timedelta(hours=random.randint(0, 8760))  # Random hour in 2024
        inject    = random.random() < anomaly_rate
        event_id  = f"SYN-{seed}-{i:06d}"
        rows.append(generate_synthetic_row(event_id, lon, lat, timestamp, inject))

    anomaly_count = sum(1 for r in rows if r["anomaly_flag"])
    log.info(f"  Generated {n_rows:,} rows ({anomaly_count} anomalies = {anomaly_count/n_rows:.1%})")
    return rows


def run(n_rows: int = 2000, seed: int = 0) -> None:
    console.rule("[bold blue]🧪 Synthetic Data Generator")
    client = bigquery.Client(project=cfg.PROJECT_ID)

    table_id = ensure_synthetic_table(client)
    rows     = generate_dataset(n_rows, cfg.DEFAULT_BBOX, seed)

    job_config = bigquery.LoadJobConfig(
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,  # Replace on re-run
        source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
    )
    job = client.load_table_from_json(rows, table_id, job_config=job_config)
    job.result()

    log.info(f"  ✅ Loaded {len(rows):,} synthetic rows → {table_id}")
    console.rule("[bold green]Done")


def parse_args():
    parser = argparse.ArgumentParser(description="Generate synthetic extreme-event data")
    parser.add_argument("--rows",  type=int, default=2000, help="Number of rows to generate")
    parser.add_argument("--seed",  type=int, default=0,    help="Random seed for reproducibility")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    run(args.rows, args.seed)
