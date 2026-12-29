"""
Unit Tests: FastAPI Prediction & Monitoring Endpoints
Air Quality Monitoring – Real-Time Anomaly Detection Platform
"""

import pytest
from fastapi.testclient import TestClient
from api.main import app
from api import main as api_main

client = TestClient(app)


def test_health_endpoint():
    response = client.get("/health")
    assert response.status_code == 200
    data = response.json()
    assert data["status"] == "HEALTHY"
    assert data["model_status"] == "disabled_unvalidated_for_openaq"
    assert "uptime_seconds" in data
    assert "database_backend" in data


def test_predict_endpoint_is_disabled_without_reviewed_openaq_labels():
    payload = {
        "sensor_id": "CAP_001",
        "timestamp": "2026-11-15T14:30:00Z",
        "location": {"lat": 48.8566, "lon": 2.3522},
        "measurements": {
            "pm2_5": 65.0,  # High
            "pm10": 110.0,
            "no2": 45.0,
            "o3": 80.0,
            "temperature": 22.0,
            "humidity": 60.0
        },
        "status": "active"
    }
    response = client.post("/predict", json=payload)
    assert response.status_code == 503
    assert "not validated for OpenAQ" in response.json()["detail"]


def test_predict_endpoint_remains_disabled_for_unvalidated_payload():
    bad_payload = {
        "sensor_id": "CAP_001",
        "timestamp": "2026-11-15T14:30:00Z",
        "location": {"lat": 48.8566, "lon": 2.3522},
        "measurements": {
            "pm2_5": 12.0,
            "pm10": 20.0,
            "no2": 30.0,
            "o3": 40.0,
            "temperature": 20.0,
            "humidity": -99.0  # Invalid
        }
    }
    response = client.post("/predict", json=bad_payload)
    assert response.status_code == 503
    assert "not validated for OpenAQ" in response.json()["detail"]


def test_get_anomalies_endpoint():
    response = client.get("/anomalies?limit=10")
    assert response.status_code == 200
    assert isinstance(response.json(), list)


def test_get_measurements_endpoint():
    response = client.get("/measurements?limit=10")
    assert response.status_code == 200
    assert isinstance(response.json(), list)


def test_measurements_endpoint_only_queries_configured_openaq_location(monkeypatch):
    queried = {}

    def get_measurements(sensor_id, limit):
        queried.update(sensor_id=sensor_id, limit=limit)
        return [{"sensor_id": sensor_id}]

    monkeypatch.setattr(api_main.db, "get_recent_measurements", get_measurements)

    response = client.get("/measurements?limit=7")

    assert response.status_code == 200
    assert queried == {"sensor_id": "OPENAQ_3847229", "limit": 7}
    assert response.json() == [{"sensor_id": "OPENAQ_3847229"}]


def test_measurements_endpoint_rejects_non_openaq_sensor():
    response = client.get("/measurements?sensor_id=CAP_001")

    assert response.status_code == 400
    assert "Only configured OpenAQ sensor" in response.json()["detail"]


def test_anomalies_endpoint_queries_only_configured_openaq_location(monkeypatch):
    queried = {}

    def get_anomalies(limit, sensor_id):
        queried.update(sensor_id=sensor_id, limit=limit)
        return []

    monkeypatch.setattr(api_main.db, "get_anomalies", get_anomalies)

    response = client.get("/anomalies?limit=8")

    assert response.status_code == 200
    assert queried == {"sensor_id": "OPENAQ_3847229", "limit": 8}


def test_get_catalog_endpoint():
    response = client.get("/catalog")
    assert response.status_code == 200
    assert isinstance(response.json(), list)


def test_catalog_endpoint_returns_only_openaq_lineage(monkeypatch):
    queried = {}

    def get_catalog_lineage(source_type):
        queried["source_type"] = source_type
        return []

    monkeypatch.setattr(api_main.db, "get_catalog_lineage", get_catalog_lineage)

    response = client.get("/catalog")

    assert response.status_code == 200
    assert queried == {"source_type": "OpenAQ API"}


def test_get_metrics_endpoint():
    response = client.get("/metrics")
    assert response.status_code == 200
    data = response.json()
    assert "predictions_total" in data
    assert "uptime_seconds" in data


def test_source_status_reports_stale_observations(monkeypatch):
    monkeypatch.setattr(
        api_main.db,
        "get_recent_measurements",
        lambda sensor_id, limit: [{
            "sensor_id": sensor_id,
            "timestamp": "2020-01-01T00:00:00+00:00",
            "source": "openaq",
        }],
    )

    response = client.get("/source-status")

    assert response.status_code == 200
    assert response.json()["status"] == "stale"
    assert response.json()["source"] == "openaq"
