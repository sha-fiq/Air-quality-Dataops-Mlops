# Screenshot evidence guide

This folder is for genuine screenshots that you capture manually from the
running project. The technical report currently shows clearly marked
placeholders; it does not claim that the application was running when the
report source was written.

## Capture safely

1. Start the service and navigate to the page listed below.
2. Capture the relevant application area with its title, time range, status, or
   timestamp visible where appropriate.
3. Before saving, remove API keys, passwords, authorization headers, browser
   cookies, personal information, and credential prompts. Never share a raw
   `.env` file or a screenshot containing its values.
4. Save the image as PNG or JPEG using the exact filename in this list.
5. Rebuild the report from the repository root. The corresponding placeholder
   page will use the image automatically.

Do not substitute a generated diagram for a screenshot of a live application.
If the service is unavailable or returns no data, capture the honest status or
empty state and explain it; do not fabricate data.

## Requested captures

| Filename | Capture location | Evidence purpose |
| --- | --- | --- |
| `01-system-architecture.png` | Project architecture view | Component and data-flow boundaries |
| `02-docker-compose-services.png` | Docker Desktop or `docker compose ps` | Service state for the demo |
| `03-api-health.png` | `http://localhost:8000/health` or API docs | API response in the captured environment |
| `04-source-status.png` | `http://localhost:8000/source-status` | Configured source and observation timestamp |
| `05-client-overview.png` | Streamlit dashboard | Client-facing status and freshness |
| `06-client-timeseries.png` | Streamlit time-series tab | Historical values and time context |
| `07-client-alerts.png` | Streamlit alerts tab | Explainable rule alert or empty state |
| `08-client-location.png` | Streamlit location/map tab | Monitored station |
| `09-client-lineage.png` | Streamlit lineage view | Catalog metadata and refresh time |
| `10-airflow-dags.png` | Airflow DAG list | Available and enabled workflows |
| `11-airflow-catalog-run.png` | Airflow catalog DAG run | Catalog task execution |
| `12-grafana-admin.png` | Admin & Pipeline Monitoring dashboard | Operational monitoring signals |
| `13-grafana-air-quality.png` | OpenAQ Air Quality Overview dashboard | Historical pollutant view |
| `14-grafana-model-benchmark.png` | Model benchmark panel | Offline synthetic benchmark, with caveat |
| `15-kafka-topics.png` | Kafka UI | Configured streaming topics |
| `16-postgresql-records.png` | Database client or query output | Persisted measurement and source time |
| `17-catalog-record.png` | Database catalog query | Lineage snapshot fields |
| `18-mlflow-experiment.png` | MLflow UI | Experiment tracking record |
| `19-test-results.png` | Terminal or test report | Exact command and result |
| `20-jira-board.png` | Team Jira board | Actual work tracking |
| `21-jira-sprint.png` | Team Jira sprint view | Actual sprint goal and scope |
| `22-jira-review.png` | Jira issue/review view | Acceptance evidence linked to work |
| `23-terminal-demo.png` | Sanitized terminal | Reproduction commands and output |
| `24-release-checklist.png` | Team handover/release checklist | Final verification and ownership |

The page-by-page instructions are in the report's **Screenshot evidence
appendix**.

## Build the PDF

From the repository root, create the output folder, run LaTeX twice, then copy
the resulting PDF into this folder's parent:

```powershell
New-Item -ItemType Directory -Force docs/technical_report/build
pdflatex -interaction=nonstopmode -halt-on-error -output-directory=docs/technical_report/build docs/technical_report/main.tex
pdflatex -interaction=nonstopmode -halt-on-error -output-directory=docs/technical_report/build docs/technical_report/main.tex
Copy-Item docs/technical_report/build/main.pdf docs/technical_report/AIR_QUALITY_TECHNICAL_REPORT.pdf
```

The source targets 50 pages, but the exact compiled page count must be verified
after screenshots are inserted. The report intentionally does not describe an
uncompiled source file as a finished 50-page PDF.
