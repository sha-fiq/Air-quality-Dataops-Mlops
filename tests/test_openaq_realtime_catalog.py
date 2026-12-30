from airflow.dags.openaq_realtime_catalog import record_openaq_catalog_snapshot


class FakeDatabase:
    def __init__(self):
        self.metrics_sensor_id = None
        self.catalog_update = None

    def get_openaq_catalog_metrics(self, sensor_id):
        self.metrics_sensor_id = sensor_id
        return {"row_count": 42, "completeness_pct": 66.7}

    def update_catalog_lineage(self, **kwargs):
        self.catalog_update = kwargs


def test_catalog_snapshot_uses_configured_station_and_database_metrics():
    database = FakeDatabase()

    metrics = record_openaq_catalog_snapshot(database, "12345")

    assert database.metrics_sensor_id == "OPENAQ_12345"
    assert metrics == {"row_count": 42, "completeness_pct": 66.7}
    assert database.catalog_update == {
        "dataset": "openaq_realtime_catalog",
        "source": "OpenAQ API v3 via Kafka",
        "step": "Validated streaming measurements",
        "dest": "air_quality_measurements",
        "rows": 42,
        "comp": 66.7,
    }
