"""Refresh the data catalog from the persisted OpenAQ streaming dataset."""

import logging
import os
from datetime import datetime, timedelta, timezone
from typing import Any, Dict

try:
    from airflow import DAG
    from airflow.operators.python import PythonOperator

    AIRFLOW_AVAILABLE = True
except ImportError:
    AIRFLOW_AVAILABLE = False

logger = logging.getLogger("OpenAQRealtimeCatalog")


def record_openaq_catalog_snapshot(
    database: Any,
    location_id: str,
) -> Dict[str, Any]:
    """Write a catalog snapshot for the configured OpenAQ station."""
    sensor_id = f"OPENAQ_{location_id}"
    metrics = database.get_openaq_catalog_metrics(sensor_id)
    database.update_catalog_lineage(
        dataset="openaq_realtime_catalog",
        source="OpenAQ API v3 via Kafka",
        step="Validated streaming measurements",
        dest="air_quality_measurements",
        rows=metrics["row_count"],
        comp=metrics["completeness_pct"],
    )
    return metrics


def refresh_openaq_catalog(**kwargs) -> Dict[str, Any]:
    """Record current OpenAQ measurement count and completeness in the catalog."""
    from database.connection import db

    location_id = os.getenv("OPENAQ_LOCATION_ID", "3847229")
    metrics = record_openaq_catalog_snapshot(db, location_id)
    logger.info(
        "Catalog snapshot recorded for OpenAQ location %s: %s rows, %.1f%% "
        "average completeness.",
        location_id,
        metrics["row_count"],
        metrics["completeness_pct"],
    )
    return metrics


if AIRFLOW_AVAILABLE:
    with DAG(
        dag_id="openaq_realtime_data_catalog",
        default_args={
            "owner": "DataOps_MLOps_Team",
            "depends_on_past": False,
            "retries": 2,
            "retry_delay": timedelta(minutes=2),
        },
        description=(
            "Refreshes OpenAQ dataset row count and completeness from PostgreSQL."
        ),
        schedule_interval="*/5 * * * *",
        start_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
        catchup=False,
        tags=["dataops", "catalog", "openaq", "monitoring"],
    ) as dag:
        refresh_catalog = PythonOperator(
            task_id="refresh_openaq_catalog",
            python_callable=refresh_openaq_catalog,
        )
