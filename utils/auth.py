"""
utils/auth.py
─────────────
Handles authentication tokens for NASA Earthdata and ESA CDSE.

Usage:
    from utils.auth import get_nasa_headers, get_esa_token
"""

import requests
from utils.logger import log
import config.settings as cfg


def get_nasa_headers() -> dict:
    """
    Returns auth headers for NASA CMR-STAC.
    NASA uses HTTP Basic Auth via a .netrc file or direct header injection.
    Falls back gracefully if no credentials are set (many endpoints are public).
    """
    if cfg.NASA_USER and cfg.NASA_PASSWORD:
        import base64
        token = base64.b64encode(f"{cfg.NASA_USER}:{cfg.NASA_PASSWORD}".encode()).decode()
        log.info("🔑 NASA: Using Basic Auth credentials.")
        return {"Authorization": f"Basic {token}"}
    log.warning("⚠️  NASA: No credentials found — using public (unauthenticated) access.")
    return {}


def get_esa_token() -> str | None:
    """
    Fetches an OAuth2 Bearer token from ESA Copernicus Data Space.
    Returns the token string, or None if credentials are missing.
    """
    if not cfg.ESA_CLIENT_ID or not cfg.ESA_CLIENT_SECRET:
        log.warning("⚠️  ESA: No credentials found — using unauthenticated access.")
        return None

    payload = {
        "grant_type":    "client_credentials",
        "client_id":     cfg.ESA_CLIENT_ID,
        "client_secret": cfg.ESA_CLIENT_SECRET,
    }

    try:
        resp = requests.post(cfg.ESA_TOKEN_URL, data=payload, timeout=15)
        resp.raise_for_status()
        token = resp.json()["access_token"]
        log.info("🔑 ESA: Bearer token acquired successfully.")
        return token
    except requests.RequestException as e:
        log.error(f"❌ ESA token fetch failed: {e}")
        return None


def get_esa_headers() -> dict:
    token = get_esa_token()
    if token:
        return {"Authorization": f"Bearer {token}"}
    return {}
