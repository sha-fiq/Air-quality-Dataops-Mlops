import pytest

from ingestion.openaq_client import OpenAQClient


class FakeResponse:
    def __init__(self, body):
        self.body = body

    def raise_for_status(self):
        return None

    def json(self):
        return self.body


class FakeSession:
    def __init__(self, location, latest):
        self.headers = {}
        self.responses = {
            "https://api.openaq.org/v3/locations/3847229": location,
            "https://api.openaq.org/v3/locations/3847229/latest": latest,
        }
        self.requests = []

    def get(self, url, params=None, timeout=None):
        self.requests.append((url, params, timeout))
        return FakeResponse(self.responses.get(url, {"results": []}))


@pytest.fixture
def fake_session():
    return FakeSession(
        location={
            "results": [{
                "id": 3847229,
                "name": "Example station",
                "coordinates": {"latitude": 34.0, "longitude": -6.0},
                "sensors": [
                    {"id": 10, "parameter": {"name": "pm25", "units": "µg/m³"}},
                    {"id": 11, "parameter": {"name": "no2", "units": "ppb"}},
                    {"id": 12, "parameter": {"name": "temperature", "units": "c"}},
                ],
            }]
        },
        latest={
            "results": [
                {
                    "sensorsId": 10,
                    "datetime": {"utc": "2026-12-25T17:00:00Z"},
                    "value": 12.5,
                },
                {
                    "sensorsId": 11,
                    "datetime": {"utc": "2026-12-25T17:00:00Z"},
                    "value": 20.0,
                },
                {
                    "sensorsId": 12,
                    "datetime": {"utc": "2026-12-25T17:00:00Z"},
                    "value": 22.0,
                },
            ]
        },
    )


def test_fetch_latest_normalizes_units_and_keeps_actual_fields(fake_session):
    client = OpenAQClient(api_key="test-key", session=fake_session)

    reading = client.fetch_latest()

    assert fake_session.headers["X-API-Key"] == "test-key"
    assert reading["source"] == "openaq"
    assert reading["sensor_id"] == "OPENAQ_3847229"
    assert reading["measurements"]["pm2_5"] == 12.5
    assert reading["measurements"]["no2"] == pytest.approx(20 * 46.0055 / 24.45)
    assert reading["measurements"]["temperature"] == 22.0
    assert "pm10" not in reading["measurements"]
    assert client.fetch_latest() is None


def test_missing_api_key_fails_explicitly(monkeypatch):
    monkeypatch.delenv("OPENAQ_API_KEY", raising=False)

    with pytest.raises(ValueError, match="OPENAQ_API_KEY is required"):
        OpenAQClient()


def test_unsupported_units_fail_explicitly(fake_session):
    fake_session.responses[
        "https://api.openaq.org/v3/locations/3847229"
    ]["results"][0]["sensors"][0]["parameter"]["units"] = "unknown"
    client = OpenAQClient(api_key="test-key", session=fake_session)

    with pytest.raises(ValueError, match="Unsupported OpenAQ unit"):
        client.fetch_latest()


def test_fetch_latest_marks_old_observations_stale(fake_session):
    for record in fake_session.responses[
        "https://api.openaq.org/v3/locations/3847229/latest"
    ]["results"]:
        record["datetime"]["utc"] = "2020-01-01T00:00:00Z"
    client = OpenAQClient(api_key="test-key", session=fake_session)

    reading = client.fetch_latest()

    assert reading["status"] == "stale"


def test_fetch_history_uses_supported_filters_and_combines_sensor_values(
    fake_session,
):
    fake_session.responses[
        "https://api.openaq.org/v3/sensors/10/measurements"
    ] = {
        "results": [{
            "period": {"datetimeFrom": {"utc": "2026-12-25T17:00:00Z"}},
            "value": 12.5,
        }]
    }
    fake_session.responses[
        "https://api.openaq.org/v3/sensors/11/measurements"
    ] = {
        "results": [{
            "period": {"datetimeFrom": {"utc": "2026-12-25T17:00:00Z"}},
            "value": 20.0,
        }]
    }
    client = OpenAQClient(api_key="test-key", session=fake_session)

    readings = client.fetch_history(days=90)

    assert len(readings) == 1
    assert readings[0]["status"] == "historical"
    assert readings[0]["source"] == "openaq"
    assert readings[0]["measurements"]["pm2_5"] == 12.5
    assert readings[0]["measurements"]["no2"] == pytest.approx(
        20 * 46.0055 / 24.45
    )
    history_requests = [
        request for request in fake_session.requests if "/measurements" in request[0]
    ]
    assert all("datetime_from" in request[1] for request in history_requests)
    assert all("datetime_to" in request[1] for request in history_requests)


def test_fetch_history_rejects_unbounded_page_size(fake_session):
    client = OpenAQClient(api_key="test-key", session=fake_session)

    with pytest.raises(ValueError, match="page_size"):
        client.fetch_history(page_size=1001)
