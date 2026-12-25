# Air Quality DataOps/MLOps

An air-quality data platform that ingests station observations from OpenAQ,
processes them through Kafka, persists measurements and rule alerts in
PostgreSQL, and exposes them through an API and dashboard. A simulator is
available for explicitly labeled demonstrations.

> **Data and model status:** OpenAQ observations are real source data, but the
> station is not guaranteed to report continuously. Check `/source-status`
> before calling the feed real-time. The bundled classifier was trained on
> generated data; it is not a model validated on OpenAQ observations.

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
   password in `.env`. Keep that file local; never commit or share the key.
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
| FastAPI docs | <http://localhost:8000/docs> |
| Source freshness | <http://localhost:8000/source-status> |
| Airflow | <http://localhost:8080> |
| MLflow | <http://localhost:5001> |
| Kafka UI | <http://localhost:8085> |

Within the Compose network, services use their Compose names (for example,
`postgres:5432` and `kafka:29092`). From the host, Kafka is published at
`localhost:9092`.

## OpenAQ data and history

OpenAQ location `3847229` is the default source. The producer polls its
`/v3/locations/{id}/latest` endpoint and publishes changed snapshots to
`raw_data`. Polling does not make the source update more often; the endpoint
can return old observations.

To publish recent station history once:

```powershell
docker compose --profile backfill run --rm openaq-backfill
```

`OPENAQ_BACKFILL_DAYS` defaults to 90. The backfill pages through supported
sensors using `datetime_from` and `datetime_to`, groups values with matching
timestamps, and marks records as historical. Live polling remains a separate
producer process.

Only reported values are stored. Unavailable pollutants remain SQL `NULL`,
not fabricated zeros. The configured station has provided PM2.5, temperature,
and humidity in the verified data; PM10, NO2, and O3 may be unavailable.
Completeness is calculated against the six modeled fields, so a valid partial
reading can have a low completeness score.

## Processing and delivery behavior

- The worker validates and cleans each Kafka record, stores the measurement
  and rule alerts in PostgreSQL, then publishes results to `processed_data`
  and `anomalies`. Invalid records are sent to `invalid_data`.
- Kafka offsets are committed only after database persistence and required
  output delivery succeed. Database upserts and anomaly checks make replay
  idempotent. The overall Kafka/PostgreSQL workflow is at-least-once, not a
  cross-system exactly-once transaction.
- `/source-status` reports whether the latest observation is fresh or older
  than `OPENAQ_MAX_STALENESS_HOURS` (24 hours by default). API service health
  and source freshness are separate signals.
- Rule alerts are transparent threshold events, not certified AQI or medical
  advice. They run only for pollutant values that are present.
- Set `DATA_SOURCE=simulator` only when deliberately demonstrating generated
  telemetry. Simulator records remain labeled `source=simulator`.

## Airflow and model limitations

Airflow uses `LocalExecutor` and a dedicated PostgreSQL metadata database. The
`air_quality_monitoring_pipeline` DAG checks data freshness and records
completeness/lineage. In OpenAQ mode, it skips supervised training and
promotion because the project does not have independently verified OpenAQ
labels. The manual Airflow historical DAG also skips simulator data in OpenAQ
mode; use the Compose backfill command above for measured history.

The current classifier uses generated telemetry and threshold-derived labels.
It demonstrates feature engineering and inference, but its metrics do not
establish accuracy on real station data. The API loads local model artifacts;
it does not currently serve a model from the MLflow Registry. Real-data model
evaluation and registry-backed serving are future work.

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
