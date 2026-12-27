#!/usr/bin/env python3
"""
FastAPI Real-Time Prediction & Telemetry Service
Air Quality Monitoring – Real-Time Anomaly Detection Platform

Required endpoints:
- GET /health: Healthcheck & service status
- POST /predict: Explicitly unavailable until an OpenAQ model is validated
- GET /anomalies: Query detected anomalies with severity filters
- GET /measurements: Query historical sensor records
- GET /catalog: Data lineage & DataOps quality metadata
- GET /metrics: Operational performance counters
"""

import os
import sys
import time
from typing import List, Optional, Dict, Any
from datetime import datetime, timezone

from fastapi import FastAPI, HTTPException, Query, status
from fastapi.middleware.cors import CORSMiddleware

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
from database.connection import db

app = FastAPI(
    title="Air Quality Monitoring – Anomaly Detection API",
    description=(
        "Configured OpenAQ measurements, source freshness, and rule-based alerts. "
        "Classifier inference is disabled until it is validated on reviewed OpenAQ labels."
    ),
    version="1.0.0",
    docs_url="/docs",
    redoc_url="/redoc"
)

# Enable CORS for Streamlit dashboard and web clients
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Operational metrics counters
SERVER_START_TIME = time.time()
PREDICTION_COUNTER = 0
OPENAQ_LOCATION_ID = int(os.getenv("OPENAQ_LOCATION_ID", "3847229"))
OPENAQ_MAX_STALENESS_HOURS = float(
    os.getenv("OPENAQ_MAX_STALENESS_HOURS", "1")
)


# Endpoints
@app.get("/health", tags=["Monitoring"])
def get_health() -> Dict[str, Any]:
    """Returns platform operational health, uptime, and database status."""
    uptime = time.time() - SERVER_START_TIME
    return {
        "status": "HEALTHY",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "uptime_seconds": round(uptime, 1),
        "database_backend": db.backend_type,
        "source_status": get_source_status(),
        "model_loaded": False,
        "model_version": None,
        "model_status": "disabled_unvalidated_for_openaq",
        "model_training_source": "synthetic_generated_telemetry",
        "total_predictions_served": PREDICTION_COUNTER
    }


@app.post("/predict", tags=["Inference"])
def predict_anomaly() -> None:
    """
    Prediction is unavailable until a model is validated on reviewed OpenAQ labels.
    """
    raise HTTPException(
        status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
        detail=(
            "Classifier inference is disabled: the available model was trained "
            "on generated data and is not validated for OpenAQ observations."
        ),
    )


@app.get("/anomalies", tags=["Data"])
def get_anomalies(
    limit: int = Query(50, ge=1, le=500),
    severity: Optional[str] = Query(None, description="Filter by severity: LOW, MEDIUM, HIGH, CRITICAL")
) -> List[Dict[str, Any]]:
    """Returns rule alerts for the configured OpenAQ location."""
    sensor_id = f"OPENAQ_{OPENAQ_LOCATION_ID}"
    anomalies = db.get_anomalies(limit=limit, sensor_id=sensor_id)
    if severity:
        anomalies = [a for a in anomalies if a.get("severity") == severity.upper()]
    return anomalies


@app.get("/measurements", tags=["Data"])
def get_measurements(
    sensor_id: Optional[str] = Query(None, description="Optional sensor filter"),
    limit: int = Query(100, ge=1, le=1000)
) -> List[Dict[str, Any]]:
    """Returns measurements only for the configured OpenAQ location."""
    configured_sensor_id = f"OPENAQ_{OPENAQ_LOCATION_ID}"
    if sensor_id and sensor_id != configured_sensor_id:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"Only configured OpenAQ sensor {configured_sensor_id} is available.",
        )
    return db.get_recent_measurements(
        sensor_id=configured_sensor_id,
        limit=limit,
    )


@app.get("/catalog", tags=["DataOps"])
def get_data_catalog() -> List[Dict[str, Any]]:
    """Returns data lineage and freshness for OpenAQ ingestion only."""
    return db.get_catalog_lineage(source_type="OpenAQ API")


@app.get("/metrics", tags=["DataOps"])
def get_operational_metrics() -> Dict[str, Any]:
    """Returns DataOps telemetry metrics."""
    return {
        "predictions_total": PREDICTION_COUNTER,
        "database_backend": db.backend_type,
        "source_status": get_source_status(),
        "uptime_seconds": round(time.time() - SERVER_START_TIME, 2),
        "current_timestamp": datetime.now(timezone.utc).isoformat()
    }


@app.get("/source-status", tags=["Monitoring"])
def get_source_status() -> Dict[str, Any]:
    """Report whether the configured OpenAQ station has recent measurements."""
    sensor_id = f"OPENAQ_{OPENAQ_LOCATION_ID}"
    records = db.get_recent_measurements(sensor_id=sensor_id, limit=1)
    if not records:
        return {
            "source": "openaq",
            "sensor_id": sensor_id,
            "status": "no_data",
            "max_staleness_hours": OPENAQ_MAX_STALENESS_HOURS,
            "last_measurement": None,
        }

    last_measurement = records[0]["timestamp"]
    timestamp = datetime.fromisoformat(
        last_measurement.replace("Z", "+00:00")
    )
    if timestamp.tzinfo is None:
        timestamp = timestamp.replace(tzinfo=timezone.utc)
    age_hours = max(
        0.0,
        (datetime.now(timezone.utc) - timestamp).total_seconds() / 3600,
    )
    return {
        "source": records[0].get("source", "unknown"),
        "sensor_id": sensor_id,
        "status": (
            "stale"
            if age_hours > OPENAQ_MAX_STALENESS_HOURS
            else "fresh"
        ),
        "max_staleness_hours": OPENAQ_MAX_STALENESS_HOURS,
        "age_hours": round(age_hours, 2),
        "last_measurement": last_measurement,
    }


if __name__ == "__main__":
    import uvicorn
    uvicorn.run("api.main:app", host="0.0.0.0", port=8000, reload=False)
