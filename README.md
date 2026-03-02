# 🛰️ Satellite Warehouse — Data Ingestion Pipeline

> **Multi-agency extreme event signal detection via a Lakehouse-based scientific data integration architecture.**
>
> A scalable ingestion pipeline that unifies heterogeneous satellite metadata from NASA, ESA, and USGS into a versioned BigQuery lakehouse, producing AI-ready datasets for extreme weather analysis.

---

## Architecture Overview

```
[NASA CMR-STAC]   [ESA CDSE-STAC]   [USGS STAC]
        \                |               /
         ──────────────────────────────
                         │
               scripts/harvester.py
               (pystac-client, auth, retry)
                         │
         ──────────────────────────────
        /                |               \
 nasa_imagery      esa_imagery        usgs_imagery
  .raw_stac         .raw_stac          .raw_stac
  (Bronze)          (Bronze)           (Bronze)
        \                |               /
         ──────────────────────────────
                         │
              satellite_warehouse
               .unified_observations   ← Gold Layer (next phase)
               .synthetic_extreme_events
```

**Medallion Architecture:**
- **Bronze** — Raw STAC metadata, one table per agency, schema-preserved
- **Gold** — Harmonised unified view (built in Data Analysis phase)
- **Synthetic** — Programmatically generated extreme-event data (original contribution)

---

## Repo Structure

```
satellite-warehouse/
├── .env.example              # Environment variable template — copy to .env
├── .gitignore
├── requirements.txt
│
├── config/
│   └── settings.py           # Central config (endpoints, project IDs, defaults)
│
├── scripts/
│   ├── bq_setup.py           # Provisions all BigQuery infrastructure (run once)
│   ├── harvester.py          # Multi-agency STAC harvester → BigQuery Bronze
│   ├── incremental_sync.py   # Delta ingestion using high-water mark
│   ├── synthetic_data.py     # Generates original synthetic extreme-event dataset
│   └── validator.py          # Ingestion & data quality validation
│
├── utils/
│   ├── auth.py               # NASA Earthdata + ESA CDSE token management
│   ├── cost_control.py       # BigQuery dry-run cost guard (protects free tier)
│   └── logger.py             # Rich terminal logger
│
├── schema/
│   ├── nasa_raw.json         # BigQuery schema + data dictionary for NASA table
│   └── esa_raw.json          # BigQuery schema + data dictionary for ESA table
│
└── tests/
    └── test_harvester.py     # Unit tests (no BQ/API connection required)
```

---

## Quick Start

### 1. Clone & Install

```bash
git clone https://github.com/YOUR_USERNAME/satellite-warehouse.git
cd satellite-warehouse

python -m venv venv
source venv/bin/activate          # Windows: venv\Scripts\activate
pip install -r requirements.txt
```

### 2. Configure Environment

```bash
cp .env.example .env
# Edit .env and fill in:
#   GCP_PROJECT_ID, NASA_EARTHDATA_USER/PASSWORD, ESA_CLIENT_ID/SECRET
```

### 3. Authenticate with Google Cloud

```bash
gcloud auth application-default login
```

### 4. Provision BigQuery Infrastructure (run once)

```bash
python scripts/bq_setup.py
```

Creates:
- `nasa_imagery.raw_stac` — partitioned by day, clustered by geometry
- `esa_imagery.raw_stac`
- `usgs_imagery.raw_stac`
- `satellite_warehouse.unified_observations`
- `satellite_warehouse.synthetic_extreme_events`

### 5. Run Initial Harvest

```bash
# All agencies, default Madrid bbox, 2024–2026
python scripts/harvester.py

# Custom options
python scripts/harvester.py \
  --agency nasa esa \
  --bbox "-5.0,35.0,5.0,45.0" \
  --start 2025-01-01 \
  --end 2026-01-01
```

### 6. Generate Synthetic Dataset

```bash
python scripts/synthetic_data.py --rows 2000 --seed 42
```

### 7. Validate Ingestion

```bash
python scripts/validator.py
```

### 8. Schedule Daily Incremental Sync

```bash
python scripts/incremental_sync.py
```

---

## Running Tests

```bash
pytest tests/ -v
```

Tests run offline — no BigQuery or API credentials required.

---

## Agency Authentication

| Agency | Auth Method | Where to Register |
|--------|-------------|-------------------|
| NASA   | HTTP Basic (Earthdata) | https://urs.earthdata.nasa.gov/ |
| ESA    | OAuth2 Client Credentials (CDSE) | https://dataspace.copernicus.eu/ |
| USGS   | Public (no auth needed) | — |

---

## STAC Endpoints (2026)

| Agency | Endpoint |
|--------|----------|
| NASA (LPCLOUD) | `https://cmr.earthdata.nasa.gov/stac/LPCLOUD` |
| ESA (CDSE) | `https://stac.dataspace.copernicus.eu/v1` |
| USGS (Landsat) | `https://landsatlook.usgs.gov/stac-server` |
| MS Planetary (mirror/testing) | `https://planetarycomputer.microsoft.com/api/stac/v1` |

---

## Cost Control (Free Tier Protection)

This pipeline includes built-in BigQuery cost safeguards:

- **Dry-run check** — every query estimates its GB scan before executing
- **Configurable limit** — set `MAX_QUERY_GB` in `.env` (default: 10 GB)
- **Partitioned tables** — time-range queries scan only relevant partitions
- **Clustered tables** — spatial queries scan only relevant geographic clusters

BigQuery free tier: **10 GB storage / 1 TB queries per month**. With partitioning + clustering enabled, this pipeline is designed to stay within free tier limits for a research project.

---

## Data Dictionary

### `{agency}_imagery.raw_stac`

| Field | Type | Description |
|-------|------|-------------|
| `id` | STRING | STAC item ID (unique per agency) |
| `agency` | STRING | Source: nasa / esa / usgs |
| `collection` | STRING | STAC collection name |
| `datetime` | TIMESTAMP | Observation time (UTC) |
| `geometry` | GEOGRAPHY | Scene footprint polygon (WGS84 native) |
| `cloud_cover` | FLOAT64 | Cloud cover % (normalised across agencies) |
| `platform` | STRING | Satellite name (e.g. sentinel-2a) |
| `instruments` | STRING | Comma-separated instrument list |
| `raw_metadata` | JSON | Full original STAC item (all agency-specific fields) |
| `ingested_at` | TIMESTAMP | Pipeline write timestamp |

### `satellite_warehouse.synthetic_extreme_events`

| Field | Type | Description |
|-------|------|-------------|
| `event_id` | STRING | Synthetic event identifier |
| `datetime` | TIMESTAMP | Simulated observation time |
| `geometry` | GEOGRAPHY | Grid point (WGS84) |
| `precipitation_mm` | FLOAT64 | Simulated precipitation rate |
| `soil_moisture` | FLOAT64 | Simulated soil moisture (0–1) |
| `temperature_c` | FLOAT64 | Physics-modelled surface temperature |
| `anomaly_flag` | BOOL | True if extreme event signature present |
| `anomaly_type` | STRING | e.g. `flash_flood_precursor` |
| `data_version` | STRING | Dataset version for reproducibility |

---

## Next Phase: Data Analysis

The Silver/Gold layer SQL transformations (harmonisation, spatial joins, unified view) are built in the **Data Analysis** phase. The ingestion pipeline delivers clean, partitioned Bronze data as input to that phase.

---

## Project Context

This is the **Ingestion Phase** of a larger project:

> *"Resilient Multi-Agency Extreme Event Signal Detection via a Lakehouse-Based Scientific Data Integration Architecture"*

**Big Data dimensions addressed:**
- **Volume** — Multi-year satellite observation archives
- **Variety** — JSON (STAC), GeoJSON geometries, synthetic SQL tables
- **Velocity** — Incremental sync (daily delta ingestion)
- **Veracity** — Validation pipeline checks NULL geometries, duplicate IDs, and invalid values

---

## License

MIT
