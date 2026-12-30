# Air Quality DataOps & MLOps Platform

An OpenAQ-only air-quality platform that collects observations from a configured
OpenAQ station, processes them through Kafka, stores them in PostgreSQL, and
provides dashboards and APIs for monitoring the data.

> **Important about freshness:** The producer polls OpenAQ every 60 seconds by
> default, but the station does not necessarily publish new measurements that
> often. The source timestamp is preserved. A successful poll or catalog refresh
> does not mean the latest station measurement is recent.

## Project location

- **GitHub repository:** [sha-fiq/air-quality-dataops-mlops](https://github.com/sha-fiq/air-quality-dataops-mlops)
- **Default branch:** `main` (GitHub uses `main`, not `master`)
- **Project root:** the `air-quality-dataops-mlops/` directory, which contains
  `docker-compose.yml`, `README.md`, and the application folders.
- **Current local workspace path:** `D:\ML-DataOps\Project-DataOps-MLOps\air-quality-dataops-mlops`

## Clone the project

In PowerShell, clone the default branch and enter the project root:

```powershell
git clone --branch main https://github.com/sha-fiq/air-quality-dataops-mlops.git
Set-Location air-quality-dataops-mlops
```

If you already cloned the project, update your local `main` branch:

```powershell
git switch main
git pull origin main
```

Feature branches may contain changes that have not yet been merged into `main`.

## Prerequisites

- Git
- Docker Desktop with the Docker Compose plugin, running Linux containers
- An OpenAQ API key for the configured OpenAQ v3 endpoint

Python is not required to start the Docker Compose platform. It is required to
run project tests directly on the host.

## Configure credentials

Create a local environment file from the example:

```powershell
Copy-Item .env.example .env
notepad .env
```

Set `OPENAQ_API_KEY` to your own key. Replace the example Airflow, Grafana
administrator, and Grafana read-only database passwords with private values.
The default OpenAQ location is `3847229`; change `OPENAQ_LOCATION_ID` if you
intend to monitor another supported location.

The `.env` file contains secrets and must remain local. Do not commit it, paste
it into source code, or share it. `.env.example` contains placeholders only.

Relevant settings:

| Variable | Purpose | Default |
| --- | --- | --- |
| `OPENAQ_API_KEY` | Authenticates OpenAQ requests | Set this yourself |
| `OPENAQ_LOCATION_ID` | OpenAQ location to monitor | `3847229` |
| `OPENAQ_POLL_INTERVAL_SECONDS` | Producer polling interval | `60` |
| `OPENAQ_MAX_STALENESS_HOURS` | Age after which readings are marked stale | `1` |
| `OPENAQ_BACKFILL_DAYS` | History range for the optional backfill command | `90` |
| `AIRFLOW_ADMIN_PASSWORD` | Airflow UI login password | Replace example |
| `GRAFANA_ADMIN_PASSWORD` | Grafana administrator password | Replace example |
| `GRAFANA_READER_PASSWORD` | Password for Grafana's read-only PostgreSQL role | Replace example |

## Start and check the platform

From the project root, build and start the services:

```powershell
docker compose up --build -d
```

Check service state and the API's source status:

```powershell
docker compose ps
Invoke-RestMethod http://localhost:8000/health
Invoke-RestMethod http://localhost:8000/source-status
```

To inspect logs:

```powershell
docker compose logs --tail=100 kafka-producer stream-processor api dashboard grafana airflow-scheduler
```

Compose runs the database migration before dependent services start. The
PostgreSQL database and Grafana data use persistent Docker volumes.

## Interfaces

| Interface | Address | What it is for |
| --- | --- | --- |
| Streamlit client dashboard | <http://localhost:8501> | Station readings, freshness, trends, alerts, location, and data lineage |
| Grafana dashboards | <http://localhost:3000> | Admin monitoring and historical air-quality views |
| FastAPI documentation | <http://localhost:8000/docs> | Explore API endpoints interactively |
| API source status | <http://localhost:8000/source-status> | Check the configured station's latest measurement and freshness |
| Airflow | <http://localhost:8080> | Enable DAGs, view task status, and inspect execution logs |
| MLflow | <http://localhost:5001> | View recorded ML experiment runs and metrics |
| Kafka UI | <http://localhost:8085> | Inspect Kafka topics and messages |

### Streamlit client dashboard

The client dashboard refreshes every 60 seconds and focuses on the configured
station. Its tabs show:

- **Time series:** available pollutant and weather trends.
- **Detected anomalies:** explainable rule alerts and their thresholds.
- **OpenAQ location:** registered station and map.
- **Model status:** explains why real OpenAQ inference is disabled.
- **DataOps lineage:** catalog and processing metadata.

Missing values are shown as unavailable, not as invented zeros. The dashboard
displays only OpenAQ data.

### Grafana dashboards

Grafana uses a provisioned PostgreSQL read-only account. It does not need the
OpenAQ API key. Its default home page is **OpenAQ Admin & Pipeline Monitoring**:

- **Admin & Pipeline Monitoring:** source observation age, catalog refresh age,
  24-hour measurement count and completeness, pollutant observations, catalog
  snapshots, and recent rule alerts.
- **OpenAQ Air Quality Overview:** historical pollutant trends, measurement
  volume, source age, completeness, alerts, and an offline ML benchmark near the
  bottom of the page.

The admin dashboard's catalog refresh age measures when Airflow last recorded a
catalog snapshot. It is separate from the OpenAQ observation age, which measures
the age of the station's latest reported measurement.

## Data flow and components

```mermaid
flowchart LR
    OpenAQ["OpenAQ v3"] --> Producer["Python polling producer"]
    Producer --> Raw["Kafka: raw_data"]
    Raw --> Worker["Python stream processor"]
    Worker --> DB[("PostgreSQL")]
    Worker --> Processed["Kafka: processed_data"]
    Worker --> Alerts["Kafka: anomalies"]
    Worker --> Invalid["Kafka: invalid_data"]
    DB --> API["FastAPI"]
    DB --> Streamlit["Streamlit client dashboard"]
    DB --> Grafana["Grafana dashboards"]
    Airflow["Airflow scheduled workflows"] -.-> DB
    MLflow["MLflow experiment tracking"] -.-> Airflow
```

1. The OpenAQ client polls the configured location, normalizes supported units,
   and publishes changed readings.
2. Kafka buffers source messages between collection and processing.
3. The Python worker validates messages, preserves unavailable values as SQL
   `NULL`, applies rule-based anomaly checks, and writes results to PostgreSQL.
4. PostgreSQL stores readings, sensor metadata, alerts, and data lineage for the
   API and dashboards.

The Compose runtime uses the Python Kafka worker. The project includes an
optional Spark parsing helper, but Compose does not run a Spark Structured
Streaming job or sink.

## OpenAQ data and history

The live producer polls OpenAQ's `/v3/locations/{id}/latest` endpoint. OpenAQ can
return an unchanged reading on multiple polls, or a reading whose timestamp is
already old. Polling frequency is **not** the station's measurement frequency.
Use `/source-status` or the Grafana observation-age panel before calling data
"current."

To load recent station history, first start the platform, then run:

```powershell
docker compose --profile backfill run --rm openaq-backfill
```

The backfill defaults to 90 days. Historical values are retained for charts and
are marked as historical; they are not live measurements.

Only values reported by OpenAQ are stored. A station may report only some of the
supported fields, so completeness can be below 100%. Rule-based alerts are
transparent threshold events; they are not certified AQI readings or medical
advice.

## Airflow workflows

Airflow DAGs are paused when created. Open <http://localhost:8080>, sign in with
the values in `.env`, and enable a DAG from the Airflow UI.

- **`openaq_realtime_data_catalog`:** runs every five minutes. It summarizes
  persisted OpenAQ row counts and average completeness in `data_lineage_catalog`.
  It reads PostgreSQL and does not poll OpenAQ or duplicate Kafka ingestion.
- **`air_quality_monitoring_pipeline`:** performs freshness and quality checks.
  Supervised training and model promotion are intentionally disabled until
  reviewed OpenAQ anomaly labels are available.
- **`air_quality_historical_backfill`:** the legacy DAG is disabled for
  ingestion. Use the Compose backfill command above instead.

List DAGs and check for parsing errors:

```powershell
docker compose exec airflow-scheduler airflow dags list
docker compose exec airflow-scheduler airflow dags list-import-errors
```

## ML performance and limitations

The bundled classifier was evaluated using **generated telemetry and
threshold-derived labels**, not real OpenAQ labels. The benchmark currently
shown in Grafana uses 40 generated test records:

| Algorithm | Accuracy | Precision | Recall | F1 | ROC-AUC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Random Forest | 0.9750 | 0.7500 | 1.0000 | 0.8571 | 1.0000 |
| Gradient Boosting | 0.9750 | 0.7500 | 1.0000 | 0.8571 | 0.9865 |

These numbers are a software benchmark only; they do **not** show how accurately
the model predicts real-world air quality. The ML table is shown in the
**OpenAQ Air Quality Overview** Grafana dashboard. The Admin dashboard is for
operational monitoring, not model performance. The Grafana benchmark is a
static snapshot; retraining or changing `ml/models/metrics.json` does not
automatically update the dashboard table.

The `/predict` endpoint does not serve predictions for OpenAQ because the model
has not been validated against reviewed real-data labels. MLflow provides
experiment tracking, but a tracked experiment is not proof of real-world model
quality.

## Tests

Tests are automated checks that compare program behavior with expected
behavior. They help catch regressions—for example, a DAG using the wrong
station, a catalog query counting non-OpenAQ records, or invalid dashboard
JSON—before changes are deployed.

From the project root, run the focused catalog and dashboard tests:

```powershell
python -m pytest tests/test_openaq_realtime_catalog.py tests/test_grafana_reader.py
```

These include a fast catalog unit test using a fake database and a dashboard
JSON/query check. Database integration tests require a reachable PostgreSQL
instance configured through `DATABASE_URL`:

```powershell
python -m pytest tests/test_database.py
```

Run the broader suite with the project services available:

```powershell
python -m pytest tests
```

## Stop the platform

Stop containers while keeping PostgreSQL, Kafka, and Grafana data:

```powershell
docker compose down
```

Start them again with `docker compose up -d`. The command below also removes
persistent volumes and **deletes the stored project data**; only use it when
you intentionally want a clean reset:

```powershell
docker compose down -v
```

## Project structure

```text
air-quality-dataops-mlops/
├── airflow/       # Airflow DAGs and plugins
├── api/           # FastAPI application
├── catalog/       # Catalog-related project files
├── dashboard/     # Streamlit client dashboard
├── database/      # PostgreSQL schema, access, and migrations
├── grafana/       # Provisioned Grafana dashboards and configuration
├── ingestion/     # OpenAQ client, Kafka producer, and history backfill
├── ml/            # Training, preprocessing, prediction, and model artifacts
├── processing/    # Validation, anomaly rules, and Kafka worker
├── tests/         # Unit and integration tests
├── docker/        # Container build definitions
├── .env.example   # Environment-variable template
├── requirements.txt
├── docker-compose.yml
└── README.md
```

## Security and data notes

- Keep `.env` local. Never commit API keys or private passwords.
- Grafana connects to PostgreSQL with a read-only account.
- Kafka/PostgreSQL processing is at-least-once, not a cross-system
  exactly-once transaction.
- Historical OpenAQ records remain historical even when shown on a chart.
- Polling health, catalog refresh health, and source measurement freshness are
  distinct signals.

For the modular technical report, start at
[the report build guide](docs/technical_report/README.md) or
[main.tex](docs/technical_report/main.tex). It assembles separate chapter
sources from `docs/technical_report/chapters/`, includes 24 screenshot slots
across five appendix pages, and provides a manual capture checklist in
[screenshots/README.md](docs/technical_report/screenshots/README.md). The
original report path remains as a compatibility entry point:
[AIR_QUALITY_TECHNICAL_REPORT.tex](docs/AIR_QUALITY_TECHNICAL_REPORT.tex).
Build commands and the 50-page target are documented in the report appendix;
the exact page count must be verified after compilation and screenshot
insertion.
The current compiled 50-page PDF is
[AIR_QUALITY_TECHNICAL_REPORT.pdf](docs/technical_report/AIR_QUALITY_TECHNICAL_REPORT.pdf).
Its screenshot slots remain placeholders until the team adds real captures.
For the existing implementation walkthrough and presentation guide, see
[AIR_QUALITY_PROJECT_DEEP_DIVE_GUIDE.pdf](docs/AIR_QUALITY_PROJECT_DEEP_DIVE_GUIDE.pdf).
