#!/usr/bin/env python3
"""
Apache Airflow Production Pipeline DAG
Air Quality Monitoring – Real-Time Anomaly Detection Platform

Implements the academic project workflow:
[Extract Sensors Data] -> [Validate Quality] -> [Train Model] -> [Evaluate Model] ->
[Model Improvement?] --(yes)--> [Deploy if Better]
                     --(no)-->  [End]

Includes Airflow Sensor, BranchPythonOperator, MLflow integration, and Slack/Email alerting.
"""

import os
import sys
import logging
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "../plugins")))

# Airflow imports
try:
    from airflow import DAG
    from airflow.operators.python import PythonOperator, BranchPythonOperator
    from airflow.operators.empty import EmptyOperator
    from airflow.sensors.python import PythonSensor
    AIRFLOW_AVAILABLE = True
except ImportError:
    AIRFLOW_AVAILABLE = False
    DAG = object

from mlflow_operator import MLflowModelEvaluationOperator

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "../..")))

logger = logging.getLogger("AirflowPipeline")
MODEL_MIN_F1 = 0.85

# Default arguments for Airflow tasks
default_args = {
    "owner": "DataOps_MLOps_Team",
    "depends_on_past": False,
    "email": ["y.lamari@uiz.ac.ma"],
    "email_on_failure": True,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

def on_pipeline_failure(context):
    """Failure callback sending notification to webhook/email."""
    task_id = context.get("task_instance").task_id
    execution_date = context.get("execution_date")
    error = context.get("exception")
    logger.error(f"[ALERT] Task {task_id} failed on {execution_date}: {error}")


# Task 1: Sensor to check data availability
def check_data_availability(**kwargs):
    """Wait until configured-source measurements are sufficiently recent."""
    from database.connection import db
    source = os.getenv("DATA_SOURCE", "openaq").lower()
    sensor_id = (
        f"OPENAQ_{os.getenv('OPENAQ_LOCATION_ID', '3847229')}"
        if source == "openaq"
        else None
    )
    records = db.get_recent_measurements(sensor_id=sensor_id, limit=1)
    if len(records) > 0:
        if source != "openaq":
            logger.info("Configured-source measurements are available.")
            return True
        timestamp = datetime.fromisoformat(
            records[0]["timestamp"].replace("Z", "+00:00")
        )
        if timestamp.tzinfo is None:
            timestamp = timestamp.replace(tzinfo=timezone.utc)
        age_hours = (
            datetime.now(timezone.utc) - timestamp
        ).total_seconds() / 3600
        max_age_hours = float(os.getenv("OPENAQ_MAX_STALENESS_HOURS", "24"))
        if age_hours <= max_age_hours:
            logger.info(
                "OpenAQ data is fresh (%.1f hours old; limit %.1f hours).",
                age_hours,
                max_age_hours,
            )
            return True
        logger.warning(
            "Latest OpenAQ measurement is %.1f hours old; freshness limit is %.1f.",
            age_hours,
            max_age_hours,
        )
        return False
    logger.warning("No configured-source measurements found. Waiting...")
    return False


# Task 2: Data Extraction & Validation
def extract_and_validate(**kwargs):
    """Extracts raw batch and computes quality completeness and freshness metrics."""
    from database.connection import db
    from processing.data_cleaning import DataCleaner
    cleaner = DataCleaner()
    records = db.get_recent_measurements(limit=200)
    completeness_scores = []
    for r in records:
        payload = {
            "sensor_id": r["sensor_id"],
            "timestamp": r["timestamp"],
            "location": {"lat": None, "lon": None},
            "measurements": {
                "pm2_5": r["pm2_5"], "pm10": r["pm10"], "no2": r["no2"],
                "o3": r["o3"], "temperature": r["temperature"], "humidity": r["humidity"]
            },
            "status": r["status"],
            "source": r.get("source", "simulator"),
        }
        _, report = cleaner.clean_record(payload)
        if "completeness_score" in report:
            completeness_scores.append(report["completeness_score"])

    completeness = (
        sum(completeness_scores) / len(completeness_scores) * 100
        if completeness_scores
        else 100.0
    )
    db.update_catalog_lineage(
        dataset="air_quality_batch",
        source=(
            "OpenAQ API"
            if os.getenv("DATA_SOURCE", "openaq").lower() == "openaq"
            else "simulator"
        ),
        step="Data Quality Validation",
        dest="air_quality_measurements",
        rows=len(records),
        comp=completeness
    )
    logger.info(f"Validated {len(records)} records. Cleanliness score: {completeness:.2f}%")
    return {"records_validated": len(records), "completeness": completeness}


# Task 3: Model Training
def train_model(**kwargs):
    """Executes ML pipeline training script and logs artifacts."""
    if os.getenv("DATA_SOURCE", "openaq").lower() == "openaq":
        from airflow.exceptions import AirflowSkipException

        raise AirflowSkipException(
            "Skipping synthetic-label training: OpenAQ history has no verified "
            "ground-truth anomaly labels, so it cannot be promoted as an OpenAQ model."
        )
    from ml.train import train_and_compare_models
    results = train_and_compare_models()
    kwargs["ti"].xcom_push(key="candidate_metrics", value=results["best_metrics"])
    kwargs["ti"].xcom_push(key="candidate_model_path", value=results["best_model_path"])
    return results["best_metrics"]


# Task 5: Decision Branching
def branch_model_decision(**kwargs):
    """Decides whether candidate outperforms threshold (F1 >= 0.85)."""
    ti = kwargs["ti"]
    evaluation_passed = ti.xcom_pull(task_ids="evaluate_candidate_model")
    passed = evaluation_passed if isinstance(evaluation_passed, bool) else (
        (evaluation_passed or 0.0) >= MODEL_MIN_F1
    )
    if passed:
        logger.info("Candidate passed the F1 threshold. Proceeding to deploy.")
        return "deploy_if_better"
    else:
        logger.warning("Candidate did not pass the F1 threshold. Skipping deployment.")
        return "pipeline_end"


# Task 6: Deploy to Production
def deploy_model(**kwargs):
    """Promotes candidate model to Production in MLflow Model Registry."""
    from ml.train import promote_to_production
    promote_to_production()
    logger.info("Candidate model successfully promoted to MLflow Production stage.")


if AIRFLOW_AVAILABLE:
    with DAG(
        dag_id="air_quality_monitoring_pipeline",
        default_args=default_args,
        description="Air Quality Real-Time Anomaly Detection Daily ETL & MLOps Pipeline",
        schedule_interval="0 2 * * *",  # Daily at 02:00 UTC
        start_date=datetime(2026, 11, 10),
        catchup=False,
        on_failure_callback=on_pipeline_failure,
        tags=["dataops", "mlops", "air-quality", "anomaly-detection"]
    ) as dag:

        wait_for_sensor_data = PythonSensor(
            task_id="wait_for_sensor_data",
            python_callable=check_data_availability,
            poke_interval=60,
            timeout=600,
            mode="reschedule"
        )

        validate_quality = PythonOperator(
            task_id="validate_quality",
            python_callable=extract_and_validate
        )

        train_candidate_model = PythonOperator(
            task_id="train_candidate_model",
            python_callable=train_model
        )

        evaluate_candidate_model = MLflowModelEvaluationOperator(
            task_id="evaluate_candidate_model",
            experiment_name=os.getenv(
                "MLFLOW_EXPERIMENT_NAME",
                "air_quality_anomaly_detection"
            ),
            metric_name="f1_score",
            min_threshold=MODEL_MIN_F1
        )

        model_improvement_branch = BranchPythonOperator(
            task_id="model_improvement_branch",
            python_callable=branch_model_decision
        )

        deploy_if_better = PythonOperator(
            task_id="deploy_if_better",
            python_callable=deploy_model
        )

        pipeline_end = EmptyOperator(
            task_id="pipeline_end"
        )

        wait_for_sensor_data >> validate_quality >> train_candidate_model >> evaluate_candidate_model >> model_improvement_branch
        model_improvement_branch >> deploy_if_better >> pipeline_end
        model_improvement_branch >> pipeline_end


if __name__ == "__main__":
    print("Air Quality Pipeline DAG structure defined.")
    if AIRFLOW_AVAILABLE:
        print(f"Airflow DAG registered: {dag.dag_id}")
    else:
        print("Airflow package is not loaded in standalone environment (used inside Docker).")
