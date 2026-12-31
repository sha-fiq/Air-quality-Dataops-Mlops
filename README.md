# OpenAQ Air Quality DataOps & MLOps

A Docker Compose platform for collecting air-quality observations from one
configured OpenAQ v3 location, processing them through Kafka, storing them in
PostgreSQL, and presenting them through dashboards and APIs.

## Features

- Polls OpenAQ and preserves source measurement timestamps.
- Processes observations with Kafka and PostgreSQL.
- Provides a Streamlit station dashboard, a FastAPI service, and Grafana
  dashboards for operations and historical measurements.
- Uses Airflow for scheduled monitoring and data-catalog tasks.
- Tracks offline ML experiments with MLflow. The included model benchmark uses
  generated data and is **not validated for real OpenAQ predictions**.

## Requirements

- Git
- Docker Desktop with Docker Compose, using Linux containers
- An OpenAQ API key

## Quick start (PowerShell)

```powershell
git clone https://github.com/sha-fiq/air-quality-dataops-mlops.git
Set-Location air-quality-dataops-mlops
Copy-Item .env.example .env
notepad .env
docker compose up --build -d
docker compose ps
Invoke-RestMethod http://localhost:8000/health
Invoke-RestMethod http://localhost:8000/source-status
```

Set `OPENAQ_API_KEY` and replace the example Airflow and Grafana passwords in
`.env` before starting. Keep `.env` private and do not commit it. The default
OpenAQ location is `3847229`.

## Interfaces

| Interface | URL | Purpose |
| --- | --- | --- |
| Streamlit client dashboard | <http://localhost:8501> | Station measurements, trends, alerts, and lineage |
| Grafana | <http://localhost:3000> | Admin monitoring and historical air-quality dashboards |
| FastAPI | <http://localhost:8000/docs> | API documentation |
| Source status | <http://localhost:8000/source-status> | Latest source observation and freshness |
| Airflow | <http://localhost:8080> | Scheduled DAGs and task logs |
| MLflow | <http://localhost:5001> | Experiment tracking |
| Kafka UI | <http://localhost:8085> | Kafka topics and messages |

Airflow DAGs are paused when created. Enable the required DAG in Airflow after
checking its configuration. The `openaq_realtime_data_catalog` DAG records
catalog summaries; it does not collect measurements.

## Data flow

```text
OpenAQ v3 -> producer -> Kafka -> processor -> PostgreSQL
                                        |          |
                                        +-> alerts +-> API, Streamlit, Grafana
Airflow -------------------------------> catalog and monitoring
```

The producer polls every 60 seconds by default, but OpenAQ may return an
unchanged or old reading. Poll frequency is not the station's measurement
frequency: use the source timestamp and freshness status when interpreting
data. Missing fields remain unavailable rather than being replaced with zero.

To load historical measurements after starting the services:

```powershell
docker compose --profile backfill run --rm openaq-backfill
```

Backfilled records are historical, not live observations. Threshold alerts are
explainable project rules; they are not official AQI or medical guidance.

## Machine-learning status

The Random Forest and Gradient Boosting benchmark was evaluated on generated
telemetry with threshold-derived labels. Its metrics are a software
demonstration, not evidence of real-world air-quality prediction accuracy.
OpenAQ inference remains disabled pending reviewed real-data labels and
validation.

## Tests

Run the focused catalog and Grafana checks:

```powershell
python -m pytest tests/test_openaq_realtime_catalog.py tests/test_grafana_reader.py
```

Database tests require a reachable PostgreSQL instance and configured
`DATABASE_URL`:

```powershell
python -m pytest tests/test_database.py
```

Run the full suite with its required services available:

```powershell
python -m pytest tests
```

Validate Compose configuration with:

```powershell
docker compose config --quiet
```

## Stop services

```powershell
docker compose down
```

This keeps persistent volumes. To remove the project's database and other
persisted Compose data, use `docker compose down -v` only when a full reset is
intended.

## Repository layout

```text
airflow/      Scheduled workflows and plugins
api/          FastAPI application
dashboard/    Streamlit client dashboard
database/     PostgreSQL schema, migrations, and access
docker/       Container build definitions
grafana/      Provisioned dashboards and data sources
ingestion/    OpenAQ client, Kafka producer, and backfill
ml/           Training, evaluation, and prediction code
processing/   Kafka processing, cleaning, and alert rules
tests/        Unit and integration tests
```
