#!/usr/bin/env python3
"""
Apache Airflow Historical Backfill DAG
Air Quality Monitoring – Real-Time Anomaly Detection Platform

Allows re-executing historical ETL, metric calculation, and anomaly detection
across past date ranges without impacting the primary daily production schedule.
"""

import os
import sys
from datetime import datetime, timedelta

try:
    from airflow import DAG
    from airflow.operators.python import PythonOperator
    from airflow.operators.empty import EmptyOperator
    AIRFLOW_AVAILABLE = True
except ImportError:
    AIRFLOW_AVAILABLE = False
    DAG = object

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "../..")))

default_args = {
    "owner": "DataOps_MLOps_Team",
    "depends_on_past": False,
    "email": ["y.lamari@uiz.ac.ma"],
    "email_on_failure": True,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

def execute_historical_backfill(**kwargs):
    """Require the OpenAQ backfill profile for all historical ingestion."""
    from airflow.exceptions import AirflowSkipException

    raise AirflowSkipException(
        "Historical ingestion is OpenAQ-only. Run "
        "`docker compose --profile backfill run --rm openaq-backfill`."
    )


if AIRFLOW_AVAILABLE:
    with DAG(
        dag_id="air_quality_historical_backfill",
        default_args=default_args,
        description="Air Quality Historical Data Backfill DAG",
        schedule_interval=None,  # Triggered manually with execution_date parameter
        start_date=datetime(2026, 11, 1),
        catchup=False,
        tags=["dataops", "backfill", "air-quality"]
    ) as backfill_dag:

        start_backfill = EmptyOperator(task_id="start_backfill")
        run_backfill = PythonOperator(
            task_id="run_historical_backfill",
            python_callable=execute_historical_backfill
        )
        end_backfill = EmptyOperator(task_id="end_backfill")

        start_backfill >> run_backfill >> end_backfill


if __name__ == "__main__":
    print("Air Quality Historical Backfill DAG defined.")
