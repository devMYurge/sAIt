"""
scripts/incremental_sync.py
────────────────────────────
Incremental ingestion using a "high-water mark" strategy.

Instead of re-downloading all history on every run, this script:
  1. Queries BigQuery for the latest ingested datetime per agency.
  2. Fetches ONLY items newer than that timestamp from each STAC API.
  3. Loads the delta rows to BigQuery (WRITE_APPEND).

Schedule this script daily (e.g., via Cloud Scheduler or cron).

Usage:
    python scripts/incremental_sync.py
    python scripts/incremental_sync.py --agency nasa esa
    python scripts/incremental_sync.py --lookback-days 7   # Safety overlap
"""

import argparse
from datetime import datetime, timedelta, timezone

from google.cloud import bigquery

import config.settings as cfg
from utils.logger import log, console
from scripts.harvester import run_harvest, print_summary


def get_high_water_mark(client: bigquery.Client, agency: str) -> str:
    """
    Returns the latest datetime in raw_stac for the given agency.
    Falls back to DEFAULT_DATE_START if the table is empty.
    """
    table_ref = cfg.bq_table(agency, "raw_stac")

    query = f"""
        SELECT
            FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', MAX(datetime)) AS latest
        FROM `{table_ref}`
        WHERE datetime IS NOT NULL
    """

    try:
        results = client.query(query).result()
        for row in results:
            if row.latest:
                log.info(f"   [{agency.upper()}] High-water mark: {row.latest}")
                return row.latest
    except Exception as e:
        log.warning(f"   [{agency.upper()}] Could not read watermark ({e}). Using default start date.")

    log.info(f"   [{agency.upper()}] No data found. Using start date: {cfg.DEFAULT_DATE_START}")
    return f"{cfg.DEFAULT_DATE_START}T00:00:00Z"


def build_date_range(watermark: str, lookback_days: int = 1) -> str:
    """
    Builds a STAC date_range string with a small lookback overlap
    to catch any late-arriving records.
    """
    dt = datetime.fromisoformat(watermark.replace("Z", "+00:00"))
    dt_with_overlap = dt - timedelta(days=lookback_days)
    start = dt_with_overlap.strftime("%Y-%m-%dT%H:%M:%SZ")
    end = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    return f"{start}/{end}"


def run_incremental(agencies: list[str], bbox: list[float], lookback_days: int = 1) -> None:
    console.rule("[bold blue]📥 Incremental Sync")
    client = bigquery.Client(project=cfg.PROJECT_ID)

    agency_ranges: dict[str, str] = {}

    log.info("\n[bold]── Resolving high-water marks ──[/bold]")
    for agency in agencies:
        watermark = get_high_water_mark(client, agency)
        date_range = build_date_range(watermark, lookback_days)
        agency_ranges[agency] = date_range
        log.info(f"   [{agency.upper()}] Will fetch: {date_range}")

    log.info("\n[bold]── Fetching new records ──[/bold]")
    all_summary: dict[str, int] = {}

    for agency, date_range in agency_ranges.items():
        summary = run_harvest([agency], bbox, date_range)
        all_summary.update(summary)

    print_summary(all_summary)


def parse_args():
    parser = argparse.ArgumentParser(
        description="Incremental (delta) sync from STAC APIs to BigQuery"
    )
    parser.add_argument(
        "--agency", nargs="+",
        choices=cfg.AGENCIES,
        default=cfg.AGENCIES,
    )
    parser.add_argument(
        "--bbox", type=str,
        default=",".join(str(x) for x in cfg.DEFAULT_BBOX),
    )
    parser.add_argument(
        "--lookback-days", type=int, default=1,
        help="Days of overlap to catch late-arriving data (default: 1)"
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    bbox = [float(x) for x in args.bbox.split(",")]
    run_incremental(args.agency, bbox, args.lookback_days)
