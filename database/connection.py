#!/usr/bin/env python3
"""
Database Connection & Storage Layer
Air Quality Monitoring – Real-Time Anomaly Detection Platform
PostgreSQL 16 Production Engine
"""

import os
import logging
from datetime import datetime, timezone
from typing import Optional, List, Dict, Any
from dotenv import load_dotenv

import psycopg2
from psycopg2.extras import RealDictCursor

load_dotenv()

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("Database")

POSTGRES_URL = os.getenv(
    "DATABASE_URL",
    "postgresql://airquality:airquality_pass@localhost:5432/airquality_db"
)


class PostgresEngine:
    """Production PostgreSQL engine using psycopg2."""

    def __init__(self, db_url: str):
        self.db_url = db_url
        with self.get_conn() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT 1;")
        self.seed_sensors()

    def get_conn(self):
        return psycopg2.connect(self.db_url)

    def seed_sensors(self):
        defaults = [
            ("CAP_001", "Station Chatelet - Paris Centre", 48.8566, 2.3522, "traffic", "active"),
            ("CAP_002", "Station Bastille - Paris Est", 48.8530, 2.3698, "urban", "active"),
            ("CAP_003", "Station Montparnasse - Paris Sud", 48.8421, 2.3219, "traffic", "active"),
            ("CAP_004", "Station Bois de Boulogne", 48.8624, 2.2492, "background", "active"),
            ("CAP_005", "Station Zone Industrielle Nord", 48.9102, 2.3855, "industrial", "active"),
        ]
        with self.get_conn() as conn:
            with conn.cursor() as cur:
                for s in defaults:
                    cur.execute("""
                        INSERT INTO sensors (sensor_id, name, location_lat, location_lon, station_type, status)
                        VALUES (%s, %s, %s, %s, %s, %s)
                        ON CONFLICT (sensor_id) DO NOTHING;
                    """, s)
            conn.commit()

    def save_measurement(self, payload: Dict[str, Any], is_clean: bool = True, completeness_score: float = 1.0) -> Optional[int]:
        meas = payload["measurements"]
        with self.get_conn() as conn:
            with conn.cursor() as cur:
                try:
                    if payload.get("source") == "openaq":
                        location = payload.get("location", {})
                        cur.execute("""
                            INSERT INTO sensors (
                                sensor_id, name, location_lat, location_lon,
                                station_type, status
                            ) VALUES (%s, %s, %s, %s, 'openaq', %s)
                            ON CONFLICT (sensor_id) DO UPDATE SET
                                name = EXCLUDED.name,
                                location_lat = EXCLUDED.location_lat,
                                location_lon = EXCLUDED.location_lon,
                                status = EXCLUDED.status;
                        """, (
                            payload["sensor_id"],
                            payload.get("source_location_name", "OpenAQ location"),
                            location.get("lat"),
                            location.get("lon"),
                            payload.get("status", "active"),
                        ))
                    cur.execute("""
                        INSERT INTO air_quality_measurements (
                            sensor_id, timestamp, pm2_5, pm10, no2, o3, temperature, humidity,
                            status, source, is_clean, completeness_score
                        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                        ON CONFLICT (sensor_id, timestamp) DO UPDATE SET
                            pm2_5 = COALESCE(EXCLUDED.pm2_5, air_quality_measurements.pm2_5),
                            pm10 = COALESCE(EXCLUDED.pm10, air_quality_measurements.pm10),
                            no2 = COALESCE(EXCLUDED.no2, air_quality_measurements.no2),
                            o3 = COALESCE(EXCLUDED.o3, air_quality_measurements.o3),
                            temperature = COALESCE(EXCLUDED.temperature, air_quality_measurements.temperature),
                            humidity = COALESCE(EXCLUDED.humidity, air_quality_measurements.humidity),
                            status = EXCLUDED.status,
                            source = EXCLUDED.source,
                            is_clean = EXCLUDED.is_clean,
                            completeness_score = EXCLUDED.completeness_score
                        RETURNING id;
                    """, (
                        payload["sensor_id"],
                        payload["timestamp"],
                        float(meas["pm2_5"]) if meas.get("pm2_5") is not None else None,
                        float(meas["pm10"]) if meas.get("pm10") is not None else None,
                        float(meas["no2"]) if meas.get("no2") is not None else None,
                        float(meas["o3"]) if meas.get("o3") is not None else None,
                        float(meas["temperature"]) if meas.get("temperature") is not None else None,
                        float(meas["humidity"]) if meas.get("humidity") is not None else None,
                        payload.get("status", "active"),
                        payload.get("source", "simulator"),
                        bool(is_clean),
                        float(completeness_score),
                    ))
                    row = cur.fetchone()
                    conn.commit()
                    return row[0] if row else None
                except Exception as e:
                    conn.rollback()
                    logger.error(f"PostgreSQL save_measurement error: {e}")
                    return None

    def save_anomaly(self, anomaly_dict: Dict[str, Any], measurement_id: Optional[int] = None) -> Optional[int]:
        with self.get_conn() as conn:
            with conn.cursor() as cur:
                try:
                    cur.execute(
                        """
                        SELECT id FROM anomalies
                        WHERE sensor_id = %s AND timestamp = %s AND anomaly_type = %s
                          AND measurement_id IS NOT DISTINCT FROM %s
                        LIMIT 1;
                        """,
                        (
                            anomaly_dict["sensor_id"],
                            anomaly_dict["timestamp"],
                            anomaly_dict["anomaly_type"],
                            measurement_id,
                        ),
                    )
                    existing = cur.fetchone()
                    if existing:
                        conn.commit()
                        return existing[0]

                    cur.execute("""
                        INSERT INTO anomalies (
                            measurement_id, sensor_id, timestamp, anomaly_type, severity,
                            rule_triggered, value_observed, threshold, is_resolved
                        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, FALSE)
                        RETURNING id;
                    """, (
                        measurement_id,
                        anomaly_dict["sensor_id"],
                        anomaly_dict["timestamp"],
                        anomaly_dict["anomaly_type"],
                        anomaly_dict["severity"],
                        anomaly_dict["rule_triggered"],
                        float(anomaly_dict["value_observed"]),
                        float(anomaly_dict["threshold"]),
                    ))
                    row = cur.fetchone()
                    conn.commit()
                    return row[0] if row else None
                except Exception as e:
                    conn.rollback()
                    logger.error(f"PostgreSQL save_anomaly error: {e}")
                    return None

    def save_prediction(self, pred_dict: Dict[str, Any]) -> Optional[int]:
        with self.get_conn() as conn:
            with conn.cursor() as cur:
                try:
                    cur.execute("""
                        INSERT INTO model_predictions (
                            model_name, model_version, sensor_id, timestamp, prediction_label,
                            anomaly_probability, is_anomaly, actual_label
                        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                        RETURNING id;
                    """, (
                        pred_dict.get("model_name", "AirQualityAnomalyClassifier"),
                        pred_dict.get("model_version", "1.0"),
                        pred_dict["sensor_id"],
                        pred_dict["timestamp"],
                        int(pred_dict["prediction_label"]),
                        float(pred_dict["anomaly_probability"]),
                        bool(pred_dict["is_anomaly"]),
                        pred_dict.get("actual_label"),
                    ))
                    row = cur.fetchone()
                    conn.commit()
                    return row[0] if row else None
                except Exception as e:
                    conn.rollback()
                    logger.error(f"PostgreSQL save_prediction error: {e}")
                    return None

    def get_recent_measurements(self, sensor_id: Optional[str] = None, limit: int = 100) -> List[Dict[str, Any]]:
        with self.get_conn() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                if sensor_id:
                    cur.execute(
                        "SELECT * FROM air_quality_measurements WHERE sensor_id = %s ORDER BY timestamp DESC LIMIT %s;",
                        (sensor_id, limit)
                    )
                else:
                    cur.execute(
                        "SELECT * FROM air_quality_measurements ORDER BY timestamp DESC LIMIT %s;",
                        (limit,)
                    )
                rows = [dict(r) for r in cur.fetchall()]
                for r in rows:
                    if isinstance(r.get("timestamp"), datetime):
                        r["timestamp"] = r["timestamp"].isoformat()
                    if isinstance(r.get("created_at"), datetime):
                        r["created_at"] = r["created_at"].isoformat()
                return rows

    def get_sensors(self) -> List[Dict[str, Any]]:
        with self.get_conn() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute("""
                    SELECT sensor_id, name, location_lat AS lat, location_lon AS lon,
                           station_type, status
                    FROM sensors
                    ORDER BY sensor_id;
                """)
                return [dict(row) for row in cur.fetchall()]

    def get_anomalies(
        self, limit: int = 50, sensor_id: Optional[str] = None
    ) -> List[Dict[str, Any]]:
        with self.get_conn() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                if sensor_id:
                    cur.execute(
                        "SELECT * FROM anomalies WHERE sensor_id = %s "
                        "ORDER BY timestamp DESC LIMIT %s;",
                        (sensor_id, limit),
                    )
                else:
                    cur.execute(
                        "SELECT * FROM anomalies ORDER BY timestamp DESC LIMIT %s;",
                        (limit,),
                    )
                rows = [dict(r) for r in cur.fetchall()]
                for r in rows:
                    if isinstance(r.get("timestamp"), datetime):
                        r["timestamp"] = r["timestamp"].isoformat()
                    if isinstance(r.get("created_at"), datetime):
                        r["created_at"] = r["created_at"].isoformat()
                return rows

    def update_catalog_lineage(self, dataset: str, source: str, step: str, dest: str, rows: int, comp: float):
        now_utc = datetime.now(timezone.utc)
        with self.get_conn() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    INSERT INTO data_lineage_catalog (
                        dataset_name, source_type, transformation_step, destination_table,
                        freshness_timestamp, row_count, completeness_pct
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s);
                """, (dataset, source, step, dest, now_utc, rows, comp))
            conn.commit()

    def get_openaq_catalog_metrics(self, sensor_id: str) -> Dict[str, Any]:
        with self.get_conn() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute(
                    """
                    SELECT COUNT(*) AS row_count,
                           COALESCE(AVG(completeness_score) * 100.0, 0.0)
                               AS completeness_pct
                    FROM air_quality_measurements
                    WHERE source = 'openaq' AND sensor_id = %s;
                    """,
                    (sensor_id,),
                )
                row = cur.fetchone()
                if row is None:
                    raise RuntimeError(
                        "OpenAQ catalog metrics query returned no aggregate row."
                    )
                return {
                    "row_count": int(row["row_count"]),
                    "completeness_pct": float(row["completeness_pct"]),
                }

    def get_catalog_lineage(
        self, source_type: Optional[str] = None
    ) -> List[Dict[str, Any]]:
        with self.get_conn() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                if source_type:
                    cur.execute(
                        "SELECT * FROM data_lineage_catalog "
                        "WHERE source_type = %s "
                        "ORDER BY freshness_timestamp DESC LIMIT 20;",
                        (source_type,),
                    )
                else:
                    cur.execute(
                        "SELECT * FROM data_lineage_catalog "
                        "ORDER BY freshness_timestamp DESC LIMIT 20;"
                    )
                rows = [dict(r) for r in cur.fetchall()]
                for r in rows:
                    if isinstance(r.get("freshness_timestamp"), datetime):
                        r["freshness_timestamp"] = r["freshness_timestamp"].isoformat()
                    if isinstance(r.get("created_at"), datetime):
                        r["created_at"] = r["created_at"].isoformat()
                return rows


class DatabaseManager:
    """Unified manager connecting directly to PostgreSQL."""

    def __init__(self, db_url: Optional[str] = None):
        self.db_url = db_url or POSTGRES_URL
        self.engine = PostgresEngine(self.db_url)
        self.backend_type = "postgresql"
        logger.info(f"DatabaseManager initialized. Active Backend: {self.backend_type}")

    def save_measurement(self, payload: Dict[str, Any], is_clean: bool = True, completeness_score: float = 1.0) -> Optional[int]:
        return self.engine.save_measurement(payload, is_clean, completeness_score)

    def save_anomaly(self, anomaly_dict: Dict[str, Any], measurement_id: Optional[int] = None) -> Optional[int]:
        return self.engine.save_anomaly(anomaly_dict, measurement_id)

    def save_prediction(self, pred_dict: Dict[str, Any]) -> Optional[int]:
        return self.engine.save_prediction(pred_dict)

    def get_recent_measurements(self, sensor_id: Optional[str] = None, limit: int = 100) -> List[Dict[str, Any]]:
        return self.engine.get_recent_measurements(sensor_id, limit)

    def get_sensors(self) -> List[Dict[str, Any]]:
        return self.engine.get_sensors()

    def get_anomalies(
        self, limit: int = 50, sensor_id: Optional[str] = None
    ) -> List[Dict[str, Any]]:
        return self.engine.get_anomalies(limit, sensor_id=sensor_id)

    def update_catalog_lineage(self, dataset: str, source: str, step: str, dest: str, rows: int, comp: float):
        self.engine.update_catalog_lineage(dataset, source, step, dest, rows, comp)

    def get_openaq_catalog_metrics(self, sensor_id: str) -> Dict[str, Any]:
        return self.engine.get_openaq_catalog_metrics(sensor_id)

    def get_catalog_lineage(
        self, source_type: Optional[str] = None
    ) -> List[Dict[str, Any]]:
        return self.engine.get_catalog_lineage(source_type=source_type)


db = DatabaseManager()

if __name__ == "__main__":
    print(f"Database Manager operational. Active Backend: {db.backend_type}")
    recs = db.get_recent_measurements(limit=5)
    print(f"Current measurement count: {len(recs)}")