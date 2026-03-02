"""
config/settings.py
──────────────────
Central configuration for all pipeline settings.
Loaded once at startup; all scripts import from here.
"""

import os
from dotenv import load_dotenv

load_dotenv()

# ── Google Cloud ──────────────────────────────────────────────────────────────
PROJECT_ID: str = os.getenv("GCP_PROJECT_ID", "your-gcp-project-id")
GCP_LOCATION: str = os.getenv("GCP_LOCATION", "US")

# ── STAC Agency Endpoints (2026 authoritative URLs) ───────────────────────────
STAC_ENDPOINTS: dict[str, str] = {
    "nasa":       "https://cmr.earthdata.nasa.gov/stac/LPCLOUD",
    "esa":        "https://stac.dataspace.copernicus.eu/v1",
    "usgs":       "https://landsatlook.usgs.gov/stac-server",
    "planetary":  "https://planetarycomputer.microsoft.com/api/stac/v1",  # Mirror / testing
}

# ── Default Collections per Agency ────────────────────────────────────────────
DEFAULT_COLLECTIONS: dict[str, str] = {
    "nasa":  "HLSL30.v2.0",        # Harmonized Landsat Sentinel 30m
    "esa":   "SENTINEL-2",
    "usgs":  "landsat-c2l2-sr",    # Landsat Collection 2 Level 2
}

# ── BigQuery Table References ─────────────────────────────────────────────────
AGENCIES: list[str] = ["nasa", "esa", "usgs"]

def bq_dataset(agency: str) -> str:
    return f"{PROJECT_ID}.{agency}_imagery"

def bq_table(agency: str, table: str = "raw_stac") -> str:
    return f"{bq_dataset(agency)}.{table}"

WAREHOUSE_DATASET: str = f"{PROJECT_ID}.satellite_warehouse"
UNIFIED_TABLE: str     = f"{WAREHOUSE_DATASET}.unified_observations"

# ── Ingestion Settings ────────────────────────────────────────────────────────
HARVEST_MAX_ITEMS: int = int(os.getenv("HARVEST_MAX_ITEMS", "100"))
DEFAULT_DATE_START: str = os.getenv("DEFAULT_DATE_START", "2024-01-01")
DEFAULT_DATE_END: str   = os.getenv("DEFAULT_DATE_END",   "2026-03-01")

_bbox_str = os.getenv("DEFAULT_BBOX", "-3.8,40.3,-3.6,40.5")
DEFAULT_BBOX: list[float] = [float(x) for x in _bbox_str.split(",")]

# ── Cost Control ──────────────────────────────────────────────────────────────
MAX_QUERY_GB: float  = float(os.getenv("MAX_QUERY_GB",  "10.0"))
DAILY_QUOTA_GB: float = float(os.getenv("DAILY_QUOTA_GB", "33.0"))

# ── NASA Auth ─────────────────────────────────────────────────────────────────
NASA_USER: str     = os.getenv("NASA_EARTHDATA_USER", "")
NASA_PASSWORD: str = os.getenv("NASA_EARTHDATA_PASSWORD", "")

# ── ESA Auth ──────────────────────────────────────────────────────────────────
ESA_CLIENT_ID: str     = os.getenv("ESA_CLIENT_ID", "")
ESA_CLIENT_SECRET: str = os.getenv("ESA_CLIENT_SECRET", "")
ESA_TOKEN_URL: str     = "https://identity.dataspace.copernicus.eu/auth/realms/CDSE/protocol/openid-connect/token"
