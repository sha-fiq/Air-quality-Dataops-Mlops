#!/usr/bin/env python3
"""
OpenAQ v3 API Client for Real-Time Air Quality Telemetry
Air Quality Monitoring – Real-Time Anomaly Detection Platform

Fetches real-time measurements from OpenAQ v3 (default location: 3847229)
and normalizes them into the platform's canonical JSON telemetry schema.
"""

import os
import time
import logging
from datetime import datetime, timezone
from typing import Dict, Any, Optional, Generator
import requests
from dotenv import load_dotenv

load_dotenv()

logger = logging.getLogger("OpenAQClient")

OPENAQ_BASE_URL = "https://api.openaq.org/v3"
DEFAULT_LOCATION_ID = os.getenv("OPENAQ_LOCATION_ID", "3847229")


class OpenAQClient:
    """Client for OpenAQ v3 REST API with canonical schema normalization."""

    PARAM_MAP = {
        "pm25": "pm2_5",
        "pm2.5": "pm2_5",
        "pm10": "pm10",
        "no2": "no2",
        "o3": "o3",
        "temperature": "temperature",
        "humidity": "humidity",
        "relativehumidity": "humidity",
    }

    def __init__(
        self,
        location_id: str = DEFAULT_LOCATION_ID,
        api_key: Optional[str] = None,
        timeout: int = 10,
    ):
        self.location_id = str(location_id)
        self.api_key = api_key or os.getenv("OPENAQ_API_KEY", "")
        self.timeout = timeout
        self.session = requests.Session()
        if self.api_key:
            self.session.headers.update({"X-API-Key": self.api_key})

    def fetch_location_metadata(self) -> Dict[str, Any]:
        """Fetches location coordinates and sensor parameter mapping."""
        url = f"{OPENAQ_BASE_URL}/locations/{self.location_id}"
        resp = self.session.get(url, timeout=self.timeout)
        resp.raise_for_status()
        results = resp.json().get("results", [])
        if not results:
            raise ValueError(f"OpenAQ location {self.location_id} not found.")
        return results[0]

    def fetch_latest_reading(self) -> Dict[str, Any]:
        """Fetches the latest measurements for the configured location."""
        meta = self.fetch_location_metadata()
        coords = meta.get("coordinates") or {}
        sensor_param_map = {}
        for s in meta.get("sensors", []):
            param_name = (s.get("parameter") or {}).get("name", "").lower()
            if param_name in self.PARAM_MAP:
                sensor_param_map[s["id"]] = self.PARAM_MAP[param_name]

        latest_url = f"{OPENAQ_BASE_URL}/locations/{self.location_id}/latest"
        resp = self.session.get(latest_url, timeout=self.timeout)
        resp.raise_for_status()
        latest_results = resp.json().get("results", [])

        measurements = {
            "pm2_5": 0.0,
            "pm10": 0.0,
            "no2": 0.0,
            "o3": 0.0,
            "temperature": 20.0,
            "humidity": 50.0,
        }
        latest_ts = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")

        for item in latest_results:
            sid = item.get("sensorsId")
            canonical_key = sensor_param_map.get(sid)
            if canonical_key and item.get("value") is not None:
                measurements[canonical_key] = round(float(item["value"]), 2)
            dt_utc = (item.get("datetime") or {}).get("utc")
            if dt_utc:
                latest_ts = dt_utc

        return {
            "sensor_id": f"OPENAQ_{self.location_id}",
            "timestamp": latest_ts,
            "location": {
                "lat": float(coords.get("latitude", 0.0)),
                "lon": float(coords.get("longitude", 0.0)),
            },
            "measurements": measurements,
            "status": "active",
            "source": "openaq_v3",
        }

    def stream_readings(
        self, interval_seconds: float = 10.0, limit: Optional[int] = None
    ) -> Generator[Dict[str, Any], None, None]:
        """Continuously polls OpenAQ v3 and yields normalized readings."""
        count = 0
        while limit is None or count < limit:
            try:
                yield self.fetch_latest_reading()
                count += 1
            except Exception as exc:
                logger.error(f"OpenAQ fetch failed for location {self.location_id}: {exc}")
                break
            if limit is None or count < limit:
                time.sleep(interval_seconds)


if __name__ == "__main__":
    import json
    logging.basicConfig(level=logging.INFO)
    client = OpenAQClient()
    print(json.dumps(client.fetch_latest_reading(), indent=2))
