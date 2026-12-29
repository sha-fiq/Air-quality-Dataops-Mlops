# Air Quality DataOps/MLOps

An OpenAQ-only air-quality data platform that polls a configured station,
processes its measurements through Kafka, persists observations and rule
alerts in PostgreSQL, and presents the results through an API and dashboard.
The runtime producer accepts only OpenAQ, the worker quarantines non-OpenAQ
records, and the API/dashboard expose only the configured OpenAQ station.

> **Freshness:** Polling OpenAQ every 60 seconds does not make the station
> measure or upload data every 60 seconds. Each observation keeps its source
> timestamp, and older observations are retained but clearly marked stale.
> Check `/source-status` before describing readings as current.

## Architecture

```mermaid
flowchart LR
    OpenAQ["OpenAQ v3"] --> Producer["Python producer"]
    Producer --> Raw["Kafka: raw_data"]
    Raw --> Worker["Python Kafka worker"]
    Worker --> DB[("PostgreSQL")]
    Worker --> Processed["Kafka: processed_data"]
    Worker --> Alerts["Kafka: anomalies"]
    Worker --> Invalid["Kafka: invalid_data"]
    DB --> API["FastAPI"]
    DB --> Dashboard["Streamlit dashboard"]
    Airflow["Airflow: freshness and quality workflows"] -.-> DB
    MLflow["MLflow: experiment tracking"] -.-> Airflow
```

The Compose deployment uses a Python Kafka consumer/worker for the live
processing path. `processing/spark_streaming.py` includes an optional Spark
DataFrame parsing helper, but Compose does not run a Spark Structured Streaming
sink or job.

## Run the platform

1. Copy `.env.example` to `.env`. Set your OpenAQ API key and a private Airflow
   password in `.env`. Set unique `GRAFANA_ADMIN_PASSWORD` and
   `GRAFANA_READER_PASSWORD` values there too. Keep `.env` local; never commit
   or share the OpenAQ key.
2. Start the services:

   ```powershell
   docker compose up --build -d
   ```

3. Check service health and source freshness:

   ```powershell
   docker compose ps
   Invoke-RestMethod http://localhost:8000/health
   Invoke-RestMethod http://localhost:8000/source-status
   ```

For an existing PostgreSQL volume, Compose runs the idempotent
`database.migrate` job before the API and stream processor start. Fresh
databases also receive the schema through PostgreSQL's initialization mount.

### Service URLs

| Service | URL |
| --- | --- |
| Streamlit dashboard | <http://localhost:8501> |
| Grafana dashboards | <http://localhost:3000> |
| FastAPI docs | <http://localhost:8000/docs> |
| Source freshness | <http://localhost:8000/source-status> |
| Airflow | <http://localhost:8080> |
| MLflow | <http://localhost:5001> |
| Kafka UI | <http://localhost:8085> |

Grafana opens on the local machine only. Sign in with
`GRAFANA_ADMIN_USERNAME` and `GRAFANA_ADMIN_PASSWORD` from `.env`. Its
provisioned OpenAQ dashboard reads PostgreSQL through a separate read-only
account; Grafana does not need the OpenAQ API key. The dashboard defaults to a
90-day range so historical observations remain visible when the station reports
infrequently; use `/source-status` to distinguish old history from current data.

Within the Compose network, services use their Compose names (for example,
`postgres:5432` and `kafka:29092`). From the host, Kafka is published at
`localhost:9092`.

## OpenAQ data and history

OpenAQ location `3847229` is the default source. The producer polls its
`/v3/locations/{id}/latest` endpoint every 60 seconds by default and publishes
changed snapshots to `raw_data`. OpenAQ may return the same measurement on
successive polls, or measurements whose timestamps are already old. Polling
cannot make the station produce data more often.
The Streamlit dashboard refreshes its view every 60 seconds. See the
[OpenAQ Latest documentation](https://docs.openaq.org/resources/latest) for
the meaning and limitations of “latest”.

To publish recent station history once:

```powershell
docker compose --profile backfill run --rm openaq-backfill
```

`OPENAQ_BACKFILL_DAYS` defaults to 90. The backfill pages through supported
sensors using `datetime_from` and `datetime_to`, groups values with matching
timestamps, and marks records as historical. Live polling remains a separate
producer process.

History/backfill is also fetched only from OpenAQ. It is retained so the
dashboard can show station trends, but historical records are labeled
`historical` and must not be presented as live readings. The latest timestamp
is used for the separate fresh/stale indicator.

Only reported values are stored. Unavailable pollutants remain SQL `NULL`,
not fabricated zeros. The configured station has provided PM2.5, temperature,
and humidity in the verified data; PM10, NO2, and O3 may be unavailable.
Completeness is calculated against the six modeled fields, so a valid partial
reading can have a low completeness score.

## Processing and delivery behavior

- The worker validates and cleans each Kafka record, stores the measurement
  and rule alerts in PostgreSQL, then publishes results to `processed_data`
  and `anomalies`. Records that are not from the configured OpenAQ sensor are
  quarantined to `invalid_data`.
- Kafka offsets are committed only after database persistence and required
  output delivery succeed. Database upserts and anomaly checks make replay
  idempotent. The overall Kafka/PostgreSQL workflow is at-least-once, not a
  cross-system exactly-once transaction.
- `/source-status` reports whether the latest observation is fresh or older
  than `OPENAQ_MAX_STALENESS_HOURS` (1 hour by default). API service health
  and source freshness are separate signals.
- Rule alerts are transparent threshold events, not certified AQI or medical
  advice. They run only for pollutant values that are present.

## Airflow and model limitations

Airflow uses `LocalExecutor` and a dedicated PostgreSQL metadata database. The
`air_quality_monitoring_pipeline` DAG checks data freshness and records
completeness/lineage for the configured OpenAQ station. Supervised training
and promotion are disabled because the project does not have independently
verified OpenAQ labels. Historical OpenAQ data is fetched by the separate
Compose backfill command above; the legacy Airflow-generated backfill workflow
is disabled.

The current classifier uses generated telemetry and threshold-derived labels.
It demonstrates feature engineering, but its metrics do not establish accuracy
on real station data. The `/predict` API is disabled and the dashboard does not
offer synthetic inference. Real-data model evaluation and registry-backed
serving can only be added after obtaining reviewed OpenAQ labels.

The tracked offline benchmark in `ml/models/metrics.json` compares two
algorithms on 40 generated test records:

| Algorithm | Accuracy | Precision | Recall | F1 | ROC-AUC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Random Forest | 0.9750 | 0.7500 | 1.0000 | 0.8571 | 1.0000 |
| Gradient Boosting | 0.9750 | 0.7500 | 1.0000 | 0.8571 | 0.9865 |

These are synthetic benchmark results, **not OpenAQ model performance**. The
Grafana dashboard labels them the same way and also shows live database
measurements, source age, completeness, and rule alerts.

## Why the platform has these components

| Component | Why it is used |
| --- | --- |
| OpenAQ client / producer | Authenticates, polls the configured station, normalizes units, tracks timestamps, and sends only changed observations. |
| Kafka | Buffers and decouples source polling from processing; a consumer can resume after a temporary processing outage. |
| Python stream processor | Validates records, preserves missing readings as `NULL`, runs explainable threshold checks, and routes invalid messages separately. |
| PostgreSQL | Keeps durable measurements, provenance, alerts, and history for queries and charts. |
| FastAPI | Provides stable health, freshness, measurements, and alert endpoints to other clients. |
| Streamlit | Lets a person inspect the configured station, time series, missing fields, alerts, and stale status. |
| Grafana | Provides provisioned time-series and operational panels using a read-only PostgreSQL account. |
| Airflow | Runs scheduled freshness and data-quality checks. It does not poll or process every Kafka message. |
| MLflow / classifier | Tracking infrastructure is retained for the MLOps project, but no classifier is trusted for OpenAQ until real reviewed labels exist. |
| Docker Compose | Starts the services together with network addresses, dependencies, health checks, and persistent volumes. |

For a minimal OpenAQ display, the indispensable path is **OpenAQ → producer →
processor → PostgreSQL → dashboard**. Kafka supports reliable decoupling and
replay; the API is useful for integrations. Airflow, MLflow, and the classifier
are supporting coursework components, not prerequisites to fetch a measurement.

## Useful checks

```powershell
docker compose logs --tail=100 stream-processor kafka-producer
docker compose exec airflow-scheduler airflow dags list
docker compose exec airflow-scheduler airflow dags list-import-errors
```

Run tests from the project root with the project environment activated:

```powershell
python -m pytest tests
```

For the full implementation walkthrough, operational runbook, presentation
script, and likely defense questions, see the
[Project Deep Dive Guide](docs/AIR_QUALITY_PROJECT_DEEP_DIVE_GUIDE.pdf).
