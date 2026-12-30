import json
from pathlib import Path

from database.grafana_reader import provision_grafana_reader


class FakeCursor:
    def __init__(self, role_exists):
        self._results = [
            ("airquality_db", "airquality"),
            (1,) if role_exists else None,
        ]
        self.executed = []

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        return False

    def execute(self, query, parameters=None):
        self.executed.append((query, parameters))

    def fetchone(self):
        return self._results.pop(0)


class FakeConnection:
    def __init__(self, role_exists):
        self.fake_cursor = FakeCursor(role_exists)

    def cursor(self):
        return self.fake_cursor


def test_provision_grafana_reader_creates_role_and_read_grants():
    connection = FakeConnection(role_exists=False)

    provision_grafana_reader(connection, "test-reader-password")

    assert len(connection.fake_cursor.executed) == 7
    role_statement = connection.fake_cursor.executed[2][0]
    assert role_statement.seq[0].string == "CREATE"
    assert role_statement.seq[2].string == "grafana_reader"


def test_provision_grafana_reader_updates_existing_role():
    connection = FakeConnection(role_exists=True)

    provision_grafana_reader(connection, "test-reader-password")

    role_statement = connection.fake_cursor.executed[2][0]
    assert role_statement.seq[0].string == "ALTER"


def test_provision_grafana_reader_rejects_empty_password():
    connection = FakeConnection(role_exists=False)

    try:
        provision_grafana_reader(connection, "")
    except ValueError as exc:
        assert "GRAFANA_READER_PASSWORD" in str(exc)
    else:
        raise AssertionError("Expected an empty reader password to be rejected")

    assert connection.fake_cursor.executed == []


def test_dashboard_benchmark_is_labeled_as_synthetic():
    project_root = Path(__file__).resolve().parents[1]
    dashboard = json.loads(
        (project_root / "grafana" / "dashboards" / "openaq-overview.json").read_text(
            encoding="utf-8"
        )
    )
    benchmark_panel = next(panel for panel in dashboard["panels"] if panel["type"] == "text")
    content = benchmark_panel["options"]["content"]

    assert "| Random Forest | 0.9750 | 0.7500 | 1.0000 | 0.8571 | 1.0000 |" in content
    assert (
        "| Gradient Boosting | 0.9750 | 0.7500 | 1.0000 | 0.8571 | 0.9865 |"
        in content
    )
    assert "**40 generated test records" in content
    assert "not OpenAQ validation" in benchmark_panel["title"]


def test_dashboard_shows_history_without_an_unresolved_station_variable():
    dashboard_path = (
        Path(__file__).resolve().parents[1]
        / "grafana"
        / "dashboards"
        / "openaq-overview.json"
    )
    dashboard = json.loads(dashboard_path.read_text(encoding="utf-8"))

    assert dashboard["time"]["from"] == "now-90d"
    assert dashboard["templating"]["list"] == []
    for panel in dashboard["panels"]:
        for target in panel.get("targets", []):
            assert "${sensor_id" not in target.get("rawSql", "")


def test_admin_dashboard_monitors_catalog_and_openaq_only():
    project_root = Path(__file__).resolve().parents[1]
    dashboard = json.loads(
        (
            project_root
            / "grafana"
            / "dashboards"
            / "openaq-admin-overview.json"
        ).read_text(encoding="utf-8")
    )

    assert dashboard["uid"] == "openaq-admin"
    assert dashboard["time"]["from"] == "now-24h"
    assert len(dashboard["panels"]) == 9
    panel_queries = [
        target["rawSql"]
        for panel in dashboard["panels"]
        for target in panel.get("targets", [])
    ]
    assert any("openaq_realtime_catalog" in query for query in panel_queries)
    assert any("MAX(timestamp)" in query for query in panel_queries)
    assert all(
        "source = 'openaq'" in query
        or "station_type = 'openaq'" in query
        or "openaq_realtime_catalog" in query
        for query in panel_queries
    )
