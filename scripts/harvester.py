"""
scripts/harvester.py
─────────────────────
Multi-agency STAC harvester for NASA, ESA, and USGS.

• Uses pystac-client as a unified interface across all agencies.
• Auto-injects auth tokens per agency (see utils/auth.py).
• Retries on flaky API responses (tenacity).
• Loads to BigQuery Bronze layer (raw_stac tables).

Usage:
    python scripts/harvester.py                    # Default: Madrid bbox, all agencies
    python scripts/harvester.py --agency nasa      # Single agency
    python scripts/harvester.py --bbox "-5,35,5,45" --start 2025-01-01 --end 2026-01-01
"""

import argparse
import json
import os
from datetime import datetime, timezone

from pystac_client import Client
from pystac_client.exceptions import APIError
from google.cloud import bigquery
from tenacity import retry, stop_after_attempt, wait_exponential, retry_if_exception_type

import config.settings as cfg
from utils.logger import log, console
from utils.auth import get_nasa_headers, get_esa_headers

# ── BigQuery client (shared) ──────────────────────────────────────────────────
_bq_client: bigquery.Client | None = None

def get_bq_client() -> bigquery.Client:
    global _bq_client
    if _bq_client is None:
        _bq_client = bigquery.Client(project=cfg.PROJECT_ID)
    return _bq_client


# ── Auth headers per agency ───────────────────────────────────────────────────
def _headers_for(agency: str) -> dict:
    if agency == "nasa":
        return get_nasa_headers()
    if agency == "esa":
        return get_esa_headers()
    return {}  # USGS / Planetary Computer are public


# ── STAC Item → BigQuery row ──────────────────────────────────────────────────
def stac_item_to_row(item, agency: str, collection: str) -> dict:
    """
    Converts a pystac Item into a flat dict matching raw_stac schema.
    Handles differences in property naming between agencies.
    """
    props = item.properties

    # Normalise datetime — some agencies put it in properties, some at item level
    dt_raw = item.datetime or props.get("datetime") or props.get("start_datetime")
    if isinstance(dt_raw, str):
        dt_str = dt_raw
    elif isinstance(dt_raw, datetime):
        dt_str = dt_raw.isoformat()
    else:
        dt_str = None

    # Normalise cloud cover — field name varies by agency/collection
    cloud_cover = (
        props.get("eo:cloud_cover")
        or props.get("cloudCover")
        or props.get("cloud_cover")
        or 0.0
    )

    # Normalise platform
    platform = props.get("platform") or props.get("constellation") or agency

    # Instruments — sometimes a list, sometimes a string
    instruments_raw = props.get("instruments", [])
    if isinstance(instruments_raw, list):
        instruments = ", ".join(instruments_raw)
    else:
        instruments = str(instruments_raw)

    # Geometry as WKT-compatible JSON string — BQ GEOGRAPHY parses GeoJSON
    geometry_str = json.dumps(item.geometry) if item.geometry else None

    return {
        "id":           item.id,
        "agency":       agency,
        "collection":   collection,
        "datetime":     dt_str,
        "geometry":     geometry_str,
        "cloud_cover":  float(cloud_cover) if cloud_cover is not None else None,
        "platform":     platform,
        "instruments":  instruments,
        "raw_metadata": json.dumps(item.to_dict()),
        "ingested_at":  datetime.now(timezone.utc).isoformat(),
    }


# ── Core harvest function ─────────────────────────────────────────────────────
@retry(
    retry=retry_if_exception_type((APIError, ConnectionError)),
    wait=wait_exponential(multiplier=1, min=2, max=30),
    stop=stop_after_attempt(4),
    reraise=True,
)
def harvest_agency(
    agency: str,
    collection: str,
    bbox: list[float],
    date_range: str,
    max_items: int = cfg.HARVEST_MAX_ITEMS,
) -> list[dict]:
    """
    Fetches STAC items from a single agency endpoint.
    Retries up to 4 times on network/API errors.
    """
    endpoint = cfg.STAC_ENDPOINTS.get(agency)
    if not endpoint:
        raise ValueError(f"Unknown agency '{agency}'. Available: {list(cfg.STAC_ENDPOINTS.keys())}")

    headers = _headers_for(agency)
    log.info(f"📡 [{agency.upper()}] Connecting to STAC endpoint: {endpoint}")

    catalog = Client.open(endpoint, headers=headers)

    search = catalog.search(
        collections=[collection],
        bbox=bbox,
        datetime=date_range,
        max_items=max_items,
    )

    items = list(search.get_items())
    log.info(f"   Found [bold]{len(items)}[/bold] items from {agency.upper()} ({collection})")

    rows = [stac_item_to_row(item, agency, collection) for item in items]
    return rows


# ── BigQuery loader ───────────────────────────────────────────────────────────
def load_to_bigquery(agency: str, rows: list[dict]) -> None:
    if not rows:
        log.warning(f"⚠️  [{agency.upper()}] No rows to load — skipping.")
        return

    client = get_bq_client()
    table_ref = cfg.bq_table(agency, "raw_stac")

    job_config = bigquery.LoadJobConfig(
        write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
        source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
        # Let BigQuery auto-detect geometry strings as GEOGRAPHY
        autodetect=False,
        schema=[
            bigquery.SchemaField("id",           "STRING"),
            bigquery.SchemaField("agency",       "STRING"),
            bigquery.SchemaField("collection",   "STRING"),
            bigquery.SchemaField("datetime",     "TIMESTAMP"),
            bigquery.SchemaField("geometry",     "GEOGRAPHY"),
            bigquery.SchemaField("cloud_cover",  "FLOAT64"),
            bigquery.SchemaField("platform",     "STRING"),
            bigquery.SchemaField("instruments",  "STRING"),
            bigquery.SchemaField("raw_metadata", "JSON"),
            bigquery.SchemaField("ingested_at",  "TIMESTAMP"),
        ],
    )

    job = client.load_table_from_json(rows, table_ref, job_config=job_config)
    job.result()  # Wait for completion

    log.info(f"   ✅ Loaded [bold]{len(rows)}[/bold] rows → {table_ref}")


# ── Main entrypoint ───────────────────────────────────────────────────────────
def run_harvest(
    agencies: list[str],
    bbox: list[float],
    date_range: str,
) -> dict[str, int]:
    """
    Runs the full harvest + load cycle for the requested agencies.
    Returns a summary dict: {agency: rows_loaded}.
    """
    summary = {}

    for agency in agencies:
        collection = cfg.DEFAULT_COLLECTIONS.get(agency)
        if not collection:
            log.warning(f"⚠️  No default collection configured for '{agency}' — skipping.")
            continue

        log.info(f"\n{'─'*50}")
        log.info(f"🛰️  Harvesting [bold]{agency.upper()}[/bold] — {collection}")
        log.info(f"   BBox: {bbox}")
        log.info(f"   Dates: {date_range}")

        try:
            rows = harvest_agency(agency, collection, bbox, date_range)
            load_to_bigquery(agency, rows)
            summary[agency] = len(rows)
        except Exception as e:
            log.error(f"❌ [{agency.upper()}] Harvest failed: {e}")
            summary[agency] = 0

    return summary


def print_summary(summary: dict[str, int]) -> None:
    console.rule("[bold green]Harvest Summary")
    total = sum(summary.values())
    for agency, count in summary.items():
        status = "✅" if count > 0 else "❌"
        console.print(f"  {status}  {agency.upper():<8} {count:>5} rows ingested")
    console.print(f"\n  [bold]Total:[/bold] {total} rows")
    console.rule()


def parse_args():
    parser = argparse.ArgumentParser(
        description="Multi-agency satellite STAC harvester → BigQuery"
    )
    parser.add_argument(
        "--agency", nargs="+",
        choices=cfg.AGENCIES,
        default=cfg.AGENCIES,
        help="Agencies to harvest (default: all)"
    )
    parser.add_argument(
        "--bbox", type=str,
        default=",".join(str(x) for x in cfg.DEFAULT_BBOX),
        help="Bounding box: min_lon,min_lat,max_lon,max_lat"
    )
    parser.add_argument(
        "--start", type=str,
        default=cfg.DEFAULT_DATE_START,
        help="Start date YYYY-MM-DD"
    )
    parser.add_argument(
        "--end", type=str,
        default=cfg.DEFAULT_DATE_END,
        help="End date YYYY-MM-DD"
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    bbox = [float(x) for x in args.bbox.split(",")]
    date_range = f"{args.start}/{args.end}"

    console.rule("[bold blue]🛰️  Satellite Warehouse — Harvester")
    summary = run_harvest(args.agency, bbox, date_range)
    print_summary(summary)
