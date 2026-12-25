# Air-quality DataOps/MLOps

## Run the platform

1. Copy `.env.example` to `.env` and configure a private Airflow password and
   your OpenAQ API key. Keep `.env` local; it is excluded from Docker build
   contexts and must not be committed.
2. Start PostgreSQL, Kafka, the idempotent schema migration, ingestion,
   processing, MLflow, Airflow, the API, and the dashboard:

   ```powershell
   docker compose up --build -d
   ```

3. Optionally backfill the configured station's recent history into Kafka:

   ```powershell
   docker compose --profile backfill run --rm openaq-backfill
   ```

   `OPENAQ_BACKFILL_DAYS` defaults to 90. Backfilled records are explicitly
   marked `historical`; live polling remains a separate producer process.
4. Open the dashboard at <http://localhost:8501>, API docs at
   <http://localhost:8000/docs>, Airflow at <http://localhost:8080>, MLflow at
   <http://localhost:5001>, and Kafka UI at <http://localhost:8085>.

Useful checks:

```powershell
docker compose ps
docker compose logs --tail=100 stream-processor kafka-producer
Invoke-RestMethod http://localhost:8000/source-status
```

For an existing PostgreSQL volume, Compose runs `database.migrate` before the
API and stream processor start. The SQL is safe to reapply. Fresh databases
also receive it through the PostgreSQL initialization mount.

## Data and processing behavior

- OpenAQ location `3847229` is the default source. The producer polls its
  `/v3/locations/{id}/latest` endpoint and publishes changed snapshots to
  `raw_data`.
- The one-time history command uses the documented `datetime_from` and
  `datetime_to` filters, pages through supported sensors, and publishes
  timestamp-matched records to the same raw topic.
- The stream processor validates and cleans each record, stores it in
  PostgreSQL, publishes cleaned records to `processed_data`, detected rule
  alerts to `anomalies`, and invalid records to `invalid_data`. Kafka offsets
  are committed only after processing succeeds. Database writes are
  idempotent so a replay does not duplicate measurements or alerts.
- The dashboard and `/source-status` report the latest source timestamp and
  flag observations older than `OPENAQ_MAX_STALENESS_HOURS` (24 hours by
  default). OpenAQ is not guaranteed to provide continuous or real-time data.
- Only values the station actually reports are stored; unavailable pollutants
  remain `NULL`, not fabricated zeros. The configured station currently reports
  PM2.5, temperature, and humidity; PM10, NO₂, and O₃ may not be available.
- Rule-based alerts operate on the parameters present in a record. The bundled
  classifier was trained on generated demonstration data, not OpenAQ labels.
  Airflow therefore skips training/promotion when `DATA_SOURCE=openaq`; real
  anomaly labels are required before a supervised model can be evaluated
  honestly. The dashboard labels the classifier as a synthetic demo.

Set `DATA_SOURCE=simulator` to deliberately run generated telemetry instead.
Simulator demo controls are explicit and records retain `source=simulator`.

## Airflow (Member 1)

Airflow uses the `LocalExecutor` and a dedicated PostgreSQL metadata database.
The main DAG waits for fresh measurements and records completeness. Newly
registered DAGs follow the Compose pause-on-creation setting; existing Airflow
metadata preserves each DAG's prior pause state. Check or trigger
`air_quality_monitoring_pipeline` from the Airflow UI. Synthetic-label model
training and promotion are skipped in OpenAQ mode. The Airflow historical
backfill DAG also skips simulator data in OpenAQ mode; use the one-time Compose
backfill command above for measured history.

```powershell
docker compose exec airflow-scheduler airflow dags list
docker compose exec airflow-scheduler airflow dags list-import-errors
```