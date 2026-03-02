"""
tests/test_harvester.py
────────────────────────
Unit tests for the harvester's data transformation logic.
These run WITHOUT connecting to BigQuery or STAC APIs.

Usage:
    pytest tests/ -v
"""

import json
from datetime import datetime, timezone
from unittest.mock import MagicMock, patch

import pytest

# ── Minimal stub for a pystac Item ───────────────────────────────────────────
class MockSTACItem:
    def __init__(self, id, datetime_val, properties, geometry):
        self.id = id
        self.datetime = datetime_val
        self.properties = properties
        self.geometry = geometry

    def to_dict(self):
        return {
            "id": self.id,
            "type": "Feature",
            "properties": self.properties,
            "geometry": self.geometry,
        }


# ── Import the function under test ────────────────────────────────────────────
from scripts.harvester import stac_item_to_row


class TestStacItemToRow:

    def _make_item(self, **kwargs):
        defaults = dict(
            id="TEST-001",
            datetime_val=datetime(2025, 6, 15, 12, 0, 0, tzinfo=timezone.utc),
            properties={"eo:cloud_cover": 15.0, "platform": "sentinel-2a", "instruments": ["MSI"]},
            geometry={"type": "Point", "coordinates": [0.0, 40.0]},
        )
        defaults.update(kwargs)
        return MockSTACItem(**defaults)

    def test_basic_row_structure(self):
        item = self._make_item()
        row = stac_item_to_row(item, "esa", "SENTINEL-2")
        assert row["id"] == "TEST-001"
        assert row["agency"] == "esa"
        assert row["collection"] == "SENTINEL-2"
        assert row["cloud_cover"] == 15.0
        assert row["platform"] == "sentinel-2a"
        assert row["instruments"] == "MSI"

    def test_geometry_is_json_string(self):
        item = self._make_item()
        row = stac_item_to_row(item, "esa", "SENTINEL-2")
        parsed = json.loads(row["geometry"])
        assert parsed["type"] == "Point"

    def test_null_geometry_handled(self):
        item = self._make_item(geometry=None)
        row = stac_item_to_row(item, "nasa", "HLSL30.v2.0")
        assert row["geometry"] is None

    def test_cloud_cover_fallback(self):
        """If no cloud_cover field at all, should default to 0.0"""
        item = self._make_item(properties={"platform": "landsat-8"})
        row = stac_item_to_row(item, "usgs", "landsat-c2l2-sr")
        assert row["cloud_cover"] == 0.0

    def test_cloud_cover_alt_field_names(self):
        """Should normalise 'cloudCover' (NASA alt name) correctly."""
        item = self._make_item(properties={"cloudCover": 42.0, "platform": "terra"})
        row = stac_item_to_row(item, "nasa", "HLSL30.v2.0")
        assert row["cloud_cover"] == 42.0

    def test_instruments_list_to_string(self):
        item = self._make_item(properties={"eo:cloud_cover": 0, "instruments": ["OLI", "TIRS"]})
        row = stac_item_to_row(item, "usgs", "landsat-c2l2-sr")
        assert row["instruments"] == "OLI, TIRS"

    def test_datetime_string_passthrough(self):
        """Some STAC items have datetime as a string in properties."""
        item = self._make_item(
            datetime_val=None,
            properties={"datetime": "2025-09-01T00:00:00Z", "eo:cloud_cover": 5.0},
        )
        row = stac_item_to_row(item, "esa", "SENTINEL-2")
        assert "2025-09-01" in row["datetime"]

    def test_ingested_at_is_set(self):
        item = self._make_item()
        row = stac_item_to_row(item, "nasa", "HLSL30.v2.0")
        assert row["ingested_at"] is not None
        assert "T" in row["ingested_at"]  # ISO format check

    def test_raw_metadata_is_json_string(self):
        item = self._make_item()
        row = stac_item_to_row(item, "esa", "SENTINEL-2")
        parsed = json.loads(row["raw_metadata"])
        assert parsed["id"] == "TEST-001"


class TestSyntheticDataGenerator:

    def test_generate_correct_count(self):
        from scripts.synthetic_data import generate_dataset
        rows = generate_dataset(100, [-3.8, 40.3, -3.6, 40.5], seed=42)
        assert len(rows) == 100

    def test_anomaly_rate_approximate(self):
        from scripts.synthetic_data import generate_dataset
        rows = generate_dataset(1000, [-3.8, 40.3, -3.6, 40.5], seed=42, anomaly_rate=0.10)
        anomaly_count = sum(1 for r in rows if r["anomaly_flag"])
        # Allow ±5% tolerance around 10%
        assert 50 <= anomaly_count <= 150

    def test_geometry_is_valid_geojson(self):
        from scripts.synthetic_data import generate_dataset
        rows = generate_dataset(10, [-3.8, 40.3, -3.6, 40.5], seed=1)
        for row in rows:
            geo = json.loads(row["geometry"])
            assert geo["type"] == "Point"
            assert len(geo["coordinates"]) == 2

    def test_seed_reproducibility(self):
        from scripts.synthetic_data import generate_dataset
        rows_a = generate_dataset(50, [-3.8, 40.3, -3.6, 40.5], seed=99)
        rows_b = generate_dataset(50, [-3.8, 40.3, -3.6, 40.5], seed=99)
        assert rows_a[0]["event_id"] == rows_b[0]["event_id"]
        assert rows_a[0]["precipitation_mm"] == rows_b[0]["precipitation_mm"]
