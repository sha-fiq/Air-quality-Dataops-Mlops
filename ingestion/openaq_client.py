"""OpenAQ API v3 client for a location's latest available sensor readings."""

import logging
import math
import os
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, Generator, Optional

import requests

logger = logging.getLogger("OpenAQ")

API_BASE_URL = "https://api.openaq.org/v3"
PARAMETER_FIELDS = {
    "pm25": "pm2_5",
    "pm10": "pm10",
    "no2": "no2",
    "o3": "o3",
    "temperature": "temperature",
    "relativehumidity": "humidity",
    "humidity": "humidity",
}
GAS_MOLECULAR_WEIGHTS = {"no2": 46.0055, "o3": 47.9982}
MOLAR_VOLUME_AT_25C_LITERS = 24.45


def _normalize_parameter(name: str) -> Optional[str]:
    compact_name = "".join(character for character in name.lower() if character.isalnum())
    return PARAMETER_FIELDS.get(compact_name)


def _normalize_value(parameter: str, unit: str, value: float) -> float:
    normalized_unit = (
        unit.lower()
        .replace("µ", "u")
        .replace("μ", "u")
        .replace("³", "3")
        .replace(" ", "")
    )
    if normalized_unit in {"ug/m3", "ugm-3", "ugm3"}:
        return value

    if parameter in GAS_MOLECULAR_WEIGHTS and normalized_unit in {"ppb", "ppm"}:
        scale = 1.0 if normalized_unit == "ppb" else 1000.0
        micrograms_per_cubic_meter = (
            GAS_MOLECULAR_WEIGHTS[parameter] / MOLAR_VOLUME_AT_25C_LITERS * scale
        )
        return value * micrograms_per_cubic_meter

    if parameter == "temperature" and normalized_unit in {
        "c", "degc", "°c", "celsius"
    }:
        return value
    if parameter == "humidity" and normalized_unit in {"%", "percent"}:
        return value

    raise ValueError(f"Unsupported OpenAQ unit '{unit}' for parameter '{parameter}'")


class OpenAQClient:
    """Fetch and normalize the latest available readings for one OpenAQ location."""

    def __init__(
        self,
        api_key: Optional[str] = None,
        location_id: Optional[int] = None,
        session: Optional[requests.Session] = None,
        timeout_seconds: float = 20.0,
        max_staleness_hours: Optional[float] = None,
    ):
        self.api_key = api_key or os.getenv("OPENAQ_API_KEY")
        if not self.api_key:
            raise ValueError(
                "OPENAQ_API_KEY is required for OpenAQ ingestion. "
                "Set it in the local .env file."
            )

        configured_location_id = (
            location_id
            if location_id is not None
            else os.getenv("OPENAQ_LOCATION_ID", "3847229")
        )
        self.location_id = int(configured_location_id)
        if self.location_id < 1:
            raise ValueError("OPENAQ_LOCATION_ID must be a positive integer")
        self.timeout_seconds = timeout_seconds
        self.max_staleness_hours = (
            max_staleness_hours
            if max_staleness_hours is not None
            else float(os.getenv("OPENAQ_MAX_STALENESS_HOURS", "24"))
        )
        if self.max_staleness_hours <= 0:
            raise ValueError("max_staleness_hours must be positive")
        self.session = session or requests.Session()
        self.session.headers.update({"X-API-Key": self.api_key})
        self.location = self._get_location()
        self._sensor_metadata = {
            str(sensor["id"]): {
                "parameter": sensor["parameter"]["name"],
                "units": sensor["parameter"]["units"],
            }
            for sensor in self.location.get("sensors", [])
            if sensor.get("id") is not None
            and sensor.get("parameter", {}).get("name")
            and sensor.get("parameter", {}).get("units")
        }
        self._last_signature = None

    def _get_json(
        self, path: str, params: Optional[Dict[str, Any]] = None
    ) -> Dict[str, Any]:
        response = self.session.get(
            f"{API_BASE_URL}{path}",
            params=params,
            timeout=self.timeout_seconds,
        )
        response.raise_for_status()
        return response.json()

    def _get_location(self) -> Dict[str, Any]:
        body = self._get_json(f"/locations/{self.location_id}")
        results = body.get("results", [])
        if not results:
            raise ValueError(f"OpenAQ location {self.location_id} was not found")
        return results[0]

    def fetch_latest(self) -> Optional[Dict[str, Any]]:
        """Return a changed snapshot of actual readings, or None if unchanged/empty."""
        body = self._get_json(f"/locations/{self.location_id}/latest")
        latest_values: Dict[str, Dict[str, Any]] = {}

        for record in body.get("results", []):
            sensor_id = record.get("sensorsId")
            metadata = self._sensor_metadata.get(str(sensor_id))
            if metadata is None:
                continue

            field = _normalize_parameter(metadata["parameter"])
            if field is None:
                continue

            raw_value = record.get("value")
            if isinstance(raw_value, bool) or not isinstance(raw_value, (int, float)):
                continue
            if not math.isfinite(raw_value):
                continue

            timestamp = record.get("datetime", {}).get("utc")
            if not timestamp:
                continue

            value = _normalize_value(
                field,
                metadata["units"],
                float(raw_value),
            )
            current = latest_values.get(field)
            if current is None or timestamp > current["timestamp"]:
                latest_values[field] = {
                    "value": value,
                    "timestamp": timestamp,
                    "sensor_id": sensor_id,
                }

        if not latest_values:
            logger.warning(
                "OpenAQ location %s has no supported latest pollutant readings",
                self.location_id,
            )
            return None

        signature = tuple(
            sorted(
                (field, item["timestamp"], item["value"])
                for field, item in latest_values.items()
            )
        )
        if signature == self._last_signature:
            return None
        self._last_signature = signature

        coordinates = self.location.get("coordinates", {})
        measurements = {
            field: latest_values[field]["value"] for field in latest_values
        }
        measurement_timestamps = {
            field: latest_values[field]["timestamp"] for field in latest_values
        }
        latest_timestamp = max(measurement_timestamps.values())
        try:
            parsed_timestamp = datetime.fromisoformat(
                latest_timestamp.replace("Z", "+00:00")
            )
        except ValueError as exc:
            raise ValueError(
                f"OpenAQ returned an invalid measurement timestamp: {latest_timestamp}"
            ) from exc
        if parsed_timestamp.tzinfo is None:
            parsed_timestamp = parsed_timestamp.replace(tzinfo=timezone.utc)
        parsed_timestamp = parsed_timestamp.astimezone(timezone.utc)
        status = (
            "stale"
            if datetime.now(timezone.utc) - parsed_timestamp
            > timedelta(hours=self.max_staleness_hours)
            else "active"
        )

        return {
            "sensor_id": f"OPENAQ_{self.location_id}",
            "timestamp": parsed_timestamp.isoformat(),
            "location": {
                "lat": coordinates.get("latitude"),
                "lon": coordinates.get("longitude"),
            },
            "measurements": measurements,
            "measurement_timestamps": measurement_timestamps,
            "status": status,
            "source": "openaq",
            "source_location_id": self.location_id,
            "source_location_name": self.location.get("name", "OpenAQ location"),
        }

    def fetch_history(
        self,
        days: int = 90,
        page_size: int = 1000,
    ) -> list:
        """Fetch supported sensor history and combine values sharing a timestamp."""
        if days < 1:
            raise ValueError("days must be at least one")
        if page_size < 1 or page_size > 1000:
            raise ValueError("page_size must be between 1 and 1000")

        end = datetime.now(timezone.utc)
        start = end - timedelta(days=days)
        params = {
            "datetime_from": start.isoformat().replace("+00:00", "Z"),
            "datetime_to": end.isoformat().replace("+00:00", "Z"),
            "limit": page_size,
        }
        history: Dict[str, Dict[str, Any]] = {}

        for sensor_id, metadata in self._sensor_metadata.items():
            field = _normalize_parameter(metadata["parameter"])
            if field is None:
                continue

            page = 1
            while True:
                body = self._get_json(
                    f"/sensors/{sensor_id}/measurements",
                    params={**params, "page": page},
                )
                records = body.get("results", [])
                for record in records:
                    raw_value = record.get("value")
                    timestamp = (
                        record.get("period", {})
                        .get("datetimeFrom", {})
                        .get("utc")
                    )
                    if (
                        isinstance(raw_value, bool)
                        or not isinstance(raw_value, (int, float))
                        or not math.isfinite(raw_value)
                        or not timestamp
                    ):
                        continue

                    parsed_timestamp = datetime.fromisoformat(
                        timestamp.replace("Z", "+00:00")
                    )
                    if parsed_timestamp.tzinfo is None:
                        parsed_timestamp = parsed_timestamp.replace(
                            tzinfo=timezone.utc
                        )
                    timestamp = parsed_timestamp.astimezone(timezone.utc).isoformat()
                    value = _normalize_value(
                        field, metadata["units"], float(raw_value)
                    )
                    reading = history.setdefault(
                        timestamp,
                        {
                            "sensor_id": f"OPENAQ_{self.location_id}",
                            "timestamp": timestamp,
                            "location": {
                                "lat": self.location.get("coordinates", {}).get(
                                    "latitude"
                                ),
                                "lon": self.location.get("coordinates", {}).get(
                                    "longitude"
                                ),
                            },
                            "measurements": {},
                            "measurement_timestamps": {},
                            "status": "historical",
                            "source": "openaq",
                            "source_location_id": self.location_id,
                            "source_location_name": self.location.get(
                                "name", "OpenAQ location"
                            ),
                        },
                    )
                    reading["measurements"][field] = value
                    reading["measurement_timestamps"][field] = timestamp

                if len(records) < page_size:
                    break
                page += 1

        return [history[timestamp] for timestamp in sorted(history)]

    def stream_latest(
        self,
        interval_seconds: float = 60.0,
        limit: Optional[int] = None,
    ) -> Generator[Dict[str, Any], None, None]:
        """Poll latest readings; yield only snapshots with new source values."""
        if interval_seconds < 1.0:
            raise ValueError("OpenAQ polling interval must be at least one second")

        published = 0
        while limit is None or published < limit:
            reading = self.fetch_latest()
            if reading is not None:
                yield reading
                published += 1
                if limit is not None and published >= limit:
                    break
            time.sleep(interval_seconds)
