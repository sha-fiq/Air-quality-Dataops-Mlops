"""
Unit Tests: Database Storage Layer
Air Quality Monitoring – Real-Time Anomaly Detection Platform
"""

import pytest
import os
import psycopg2
from database.connection import DatabaseManager


@pytest.fixture
def test_db():
    db_url = os.getenv("DATABASE_URL")
    if not db_url:
        pytest.skip("DATABASE_URL is not configured")

    try:
        manager = DatabaseManager(db_url=db_url)
    except psycopg2.OperationalError as exc:
        pytest.skip(f"PostgreSQL test database is unavailable: {exc}")

    with manager.engine.get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "DELETE FROM model_predictions WHERE sensor_id = 'CAP_001';"
                "DELETE FROM anomalies WHERE sensor_id = 'CAP_001';"
                "DELETE FROM air_quality_measurements WHERE sensor_id = 'CAP_001';"
                "DELETE FROM data_lineage_catalog WHERE dataset_name = 'test_batch';"
                "DELETE FROM sensors WHERE sensor_id = 'OPENAQ_TEST_DB';"
            )
        conn.commit()

    yield manager

    with manager.engine.get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "DELETE FROM model_predictions WHERE sensor_id = 'CAP_001';"
                "DELETE FROM anomalies WHERE sensor_id = 'CAP_001';"
                "DELETE FROM air_quality_measurements WHERE sensor_id = 'CAP_001';"
                "DELETE FROM data_lineage_catalog WHERE dataset_name = 'test_batch';"
                "DELETE FROM sensors WHERE sensor_id = 'OPENAQ_TEST_DB';"
            )
        conn.commit()


def test_seed_sensors(test_db):
    recs = test_db.get_recent_measurements(limit=10)
    # Check that query executes without syntax error
    assert isinstance(recs, list)


def test_save_measurement(test_db):
    payload = {
        "sensor_id": "CAP_001",
        "timestamp": "2026-11-15T12:00:00Z",
        "measurements": {
            "pm2_5": 14.2,
            "pm10": 28.5,
            "no2": 35.1,
            "o3": 65.4,
            "temperature": 21.0,
            "humidity": 60.0
        },
        "status": "active"
    }
    m_id = test_db.save_measurement(payload)
    assert m_id is not None
    assert m_id > 0

    updated_payload = {
        **payload,
        "measurements": {
            **payload["measurements"],
            "pm2_5": None,
            "pm10": 30.0,
        },
    }
    updated_id = test_db.save_measurement(updated_payload)
    assert updated_id == m_id

    recent = test_db.get_recent_measurements(sensor_id="CAP_001", limit=1)
    assert len(recent) == 1
    assert recent[0]["pm2_5"] == 14.2
    assert recent[0]["pm10"] == 30.0


def test_save_partial_openaq_measurement(test_db):
    payload = {
        "sensor_id": "OPENAQ_TEST_DB",
        "timestamp": "2026-12-25T17:00:00Z",
        "location": {"lat": 34.0, "lon": -6.0},
        "measurements": {
            "pm2_5": 12.5,
            "pm10": None,
            "no2": 24.0,
            "o3": None,
            "temperature": None,
            "humidity": None,
        },
        "status": "active",
        "source": "openaq",
        "source_location_name": "OpenAQ test station",
    }

    measurement_id = test_db.save_measurement(
        payload,
        completeness_score=2 / 6,
    )

    assert measurement_id is not None
    with test_db.engine.get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT pm2_5, pm10, no2, source FROM air_quality_measurements WHERE id = %s;",
                (measurement_id,),
            )
            assert cur.fetchone() == (12.5, None, 24.0, "openaq")
        conn.commit()


def test_save_anomaly(test_db):
    anomaly = {
        "sensor_id": "CAP_001",
        "timestamp": "2026-11-15T12:00:00Z",
        "anomaly_type": "PM2_5_ALERT",
        "severity": "HIGH",
        "rule_triggered": "PM2.5 >= 50.0",
        "value_observed": 55.4,
        "threshold": 50.0
    }
    a_id = test_db.save_anomaly(anomaly)
    assert a_id is not None
    assert a_id > 0

    anomalies = test_db.get_anomalies(limit=50)
    assert len(anomalies) >= 1
    assert any(a["anomaly_type"] == "PM2_5_ALERT" for a in anomalies)
    sensor_anomalies = test_db.get_anomalies(
        limit=50,
        sensor_id="CAP_001",
    )
    assert all(a["sensor_id"] == "CAP_001" for a in sensor_anomalies)


def test_save_anomaly_is_idempotent(test_db):
    anomaly = {
        "sensor_id": "CAP_001",
        "timestamp": "2026-11-15T12:01:00Z",
        "anomaly_type": "PM2_5_ALERT",
        "severity": "HIGH",
        "rule_triggered": "PM2.5 >= 50.0",
        "value_observed": 55.4,
        "threshold": 50.0,
    }

    first_id = test_db.save_anomaly(anomaly)
    second_id = test_db.save_anomaly(anomaly)

    assert first_id is not None
    assert second_id == first_id


def test_save_prediction(test_db):
    pred = {
        "model_name": "RandomForest",
        "model_version": "1.0",
        "sensor_id": "CAP_001",
        "timestamp": "2026-11-15T12:00:00Z",
        "prediction_label": 1,
        "anomaly_probability": 0.88,
        "is_anomaly": True,
        "actual_label": 1
    }
    p_id = test_db.save_prediction(pred)
    assert p_id is not None
    assert p_id > 0


def test_catalog_lineage(test_db):
    test_db.update_catalog_lineage(
        dataset="test_batch",
        source="unit_test",
        step="test_step",
        dest="test_table",
        rows=10,
        comp=100.0
    )
    catalog = test_db.get_catalog_lineage(source_type="unit_test")
    assert len(catalog) >= 1
    assert catalog[0]["dataset_name"] == "test_batch"


def test_openaq_catalog_metrics(test_db):
    base_payload = {
        "sensor_id": "OPENAQ_TEST_DB",
        "location": {"lat": 34.0, "lon": -6.0},
        "measurements": {
            "pm2_5": 12.5,
            "pm10": None,
            "no2": 24.0,
            "o3": None,
            "temperature": None,
            "humidity": None,
        },
        "status": "active",
        "source": "openaq",
        "source_location_name": "OpenAQ test station",
    }
    test_db.save_measurement(
        {**base_payload, "timestamp": "2026-12-29T17:00:00Z"},
        completeness_score=2 / 6,
    )
    test_db.save_measurement(
        {**base_payload, "timestamp": "2026-12-29T18:00:00Z"},
        completeness_score=4 / 6,
    )

    metrics = test_db.engine.get_openaq_catalog_metrics("OPENAQ_TEST_DB")

    assert metrics["row_count"] == 2
    assert metrics["completeness_pct"] == pytest.approx(50.0)
