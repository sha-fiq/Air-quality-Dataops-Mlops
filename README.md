# Air-quality-Dataops-Mlops

## Airflow (Member 1)

Airflow uses a dedicated PostgreSQL database (`airflow`) and the `LocalExecutor`.
The Airflow image installs the project dependencies needed by the DAG tasks.

1. Configure `AIRFLOW_ADMIN_USERNAME`, `AIRFLOW_ADMIN_PASSWORD`, and
   `AIRFLOW_ADMIN_EMAIL` in `.env` before the first startup. Use a private
   password; the Compose defaults are only intended for a local demonstration.
2. Build the image, initialize the metadata database, then start the services:

   ```powershell
   docker compose build airflow-init
   docker compose up -d airflow-init
   docker compose up -d airflow-webserver airflow-scheduler
   ```

3. Open `http://localhost:8080`, sign in using the configured account, and
   enable or manually trigger `air_quality_monitoring_pipeline`.

The DAG is paused on creation. Check service health and DAG parsing with:

```powershell
docker compose ps airflow-webserver airflow-scheduler
docker compose exec airflow-scheduler airflow dags list
docker compose exec airflow-scheduler airflow dags list-import-errors
```

The production DAG uses `MLflowModelEvaluationOperator` to evaluate the
training task's `f1_score` XCom against the promotion threshold.