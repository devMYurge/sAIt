"""
scripts/bq_setup.py
────────────────────
Provisions all BigQuery infrastructure:
  • One dataset per agency  (nasa_imagery, esa_imagery, usgs_imagery)
  • raw_stac table per agency — partitioned by datetime, clustered by geometry
  • satellite_warehouse dataset with unified_observations table

Run this ONCE before any ingestion.

Usage:
    python scripts/bq_setup.py
"""

from google.cloud import bigquery
from utils.logger import log
import config.settings as cfg


# ── Schema Definition ─────────────────────────────────────────────────────────

RAW_STAC_SCHEMA = [
    bigquery.SchemaField("id",           "STRING",    description="STAC item ID"),
    bigquery.SchemaField("agency",       "STRING",    description="Source agency (nasa/esa/usgs)"),
    bigquery.SchemaField("collection",   "STRING",    description="STAC collection name"),
    bigquery.SchemaField("datetime",     "TIMESTAMP", description="Observation timestamp (UTC)"),
    bigquery.SchemaField("geometry",     "GEOGRAPHY", description="Footprint polygon (WGS84)"),
    bigquery.SchemaField("cloud_cover",  "FLOAT64",   description="Cloud cover percentage (0-100)"),
    bigquery.SchemaField("platform",     "STRING",    description="Satellite platform name"),
    bigquery.SchemaField("instruments",  "STRING",    description="Comma-separated instrument list"),
    bigquery.SchemaField("raw_metadata", "JSON",      description="Full STAC item JSON (all properties)"),
    bigquery.SchemaField("ingested_at",  "TIMESTAMP", description="Pipeline ingestion timestamp"),
]

UNIFIED_SCHEMA = [
    bigquery.SchemaField("id",              "STRING",    description="Source STAC item ID"),
    bigquery.SchemaField("agency",          "STRING",    description="Source agency"),
    bigquery.SchemaField("collection",      "STRING",    description="Source collection"),
    bigquery.SchemaField("datetime",        "TIMESTAMP", description="Observation timestamp (UTC)"),
    bigquery.SchemaField("geometry",        "GEOGRAPHY", description="Footprint polygon (WGS84)"),
    bigquery.SchemaField("cloud_cover",     "FLOAT64",   description="Cloud cover %"),
    bigquery.SchemaField("platform",        "STRING",    description="Satellite platform"),
    bigquery.SchemaField("resolution_m",    "FLOAT64",   description="Spatial resolution in metres"),
    bigquery.SchemaField("phenomenon",      "STRING",    description="Scientific phenomenon tag"),
    bigquery.SchemaField("source_table",    "STRING",    description="Origin BQ table"),
    bigquery.SchemaField("harmonized_at",   "TIMESTAMP", description="Harmonisation timestamp"),
]


def create_agency_dataset(client: bigquery.Client, agency: str) -> None:
    dataset_id = cfg.bq_dataset(agency)
    dataset = bigquery.Dataset(dataset_id)
    dataset.location = cfg.GCP_LOCATION
    dataset.description = f"Raw STAC metadata ingested from {agency.upper()}."
    client.create_dataset(dataset, exists_ok=True)
    log.info(f"  📂 Dataset ready: {dataset_id}")


def create_raw_table(client: bigquery.Client, agency: str) -> None:
    table_id = cfg.bq_table(agency, "raw_stac")
    table = bigquery.Table(table_id, schema=RAW_STAC_SCHEMA)

    # Partition by day — cuts query cost on time-range filters
    table.time_partitioning = bigquery.TimePartitioning(
        type_=bigquery.TimePartitioningType.DAY,
        field="datetime",
        expiration_ms=None,  # No automatic expiry — keep data forever
    )

    # Cluster on geometry for fast ST_ spatial joins
    table.clustering_fields = ["geometry", "agency"]

    table.description = (
        f"Bronze layer: raw STAC metadata for {agency.upper()} satellite observations. "
        "Partitioned by datetime, clustered by geometry+agency."
    )

    client.create_table(table, exists_ok=True)
    log.info(f"  📋 Table ready:   {table_id}")


def create_warehouse_dataset(client: bigquery.Client) -> None:
    dataset = bigquery.Dataset(cfg.WAREHOUSE_DATASET)
    dataset.location = cfg.GCP_LOCATION
    dataset.description = (
        "Gold layer: unified, harmonised satellite observations "
        "from all agencies. AI/analysis-ready."
    )
    client.create_dataset(dataset, exists_ok=True)
    log.info(f"  📂 Warehouse dataset ready: {cfg.WAREHOUSE_DATASET}")


def create_unified_table(client: bigquery.Client) -> None:
    table = bigquery.Table(cfg.UNIFIED_TABLE, schema=UNIFIED_SCHEMA)
    table.time_partitioning = bigquery.TimePartitioning(field="datetime")
    table.clustering_fields = ["agency", "geometry"]
    table.description = (
        "Unified satellite observation table (Gold layer). "
        "Schema-harmonised across NASA, ESA, and USGS."
    )
    client.create_table(table, exists_ok=True)
    log.info(f"  📋 Unified table ready: {cfg.UNIFIED_TABLE}")


def setup_all() -> None:
    log.info(f"🚀 Setting up BigQuery infrastructure in project: [bold]{cfg.PROJECT_ID}[/bold]")
    client = bigquery.Client(project=cfg.PROJECT_ID)

    log.info("\n[bold]── Agency Datasets & Tables ──[/bold]")
    for agency in cfg.AGENCIES:
        log.info(f"\n  🛰️  {agency.upper()}")
        create_agency_dataset(client, agency)
        create_raw_table(client, agency)

    log.info("\n[bold]── Data Warehouse ──[/bold]")
    create_warehouse_dataset(client)
    create_unified_table(client)

    log.info("\n[green bold]✅ All infrastructure provisioned successfully.[/green bold]")
    log.info(
        "Next step: Run [bold]python scripts/harvester.py[/bold] to begin ingestion."
    )


if __name__ == "__main__":
    setup_all()
