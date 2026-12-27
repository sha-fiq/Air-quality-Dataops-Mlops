"""
Unit Tests: Spark & Python Streaming Micro-batch Processor
Air Quality Monitoring – Real-Time Anomaly Detection Platform
"""

import pytest
from processing.spark_streaming import (
    SparkStreamProcessor,
    commit_processed_offset,
)


@pytest.fixture
def processor():
    return SparkStreamProcessor()


def test_process_single_message_normal(processor):
    normal_msg = {
        "sensor_id": "CAP_001",
        "timestamp": "2026-11-15T10:00:00Z",
        "location": {"lat": 48.8566, "lon": 2.3522},
        "measurements": {
            "pm2_5": 12.0, "pm10": 25.0, "no2": 35.0,
            "o3": 40.0, "temperature": 20.0, "humidity": 65.0
        },
        "status": "active"
    }
    result = processor.process_message(normal_msg)
    assert result["has_anomaly"] is False
    assert result["quality_report"]["is_clean"] is True
    assert len(result["anomalies"]) == 0


def test_process_single_message_anomaly(processor):
    anom_msg = {
        "sensor_id": "CAP_002",
        "timestamp": "2026-11-15T11:00:00Z",
        "location": {"lat": 48.8530, "lon": 2.3698},
        "measurements": {
            "pm2_5": 85.0, "pm10": 160.0, "no2": 45.0,
            "o3": 50.0, "temperature": 21.0, "humidity": 60.0
        },
        "status": "active"
    }
    result = processor.process_message(anom_msg)
    assert result["has_anomaly"] is True
    assert len(result["anomalies"]) >= 1


def test_process_batch(processor):
    batch = [
        {
            "sensor_id": f"CAP_00{i}",
            "timestamp": f"2026-11-15T12:0{i}:00Z",
            "location": {"lat": 48.8566, "lon": 2.3522},
            "measurements": {"pm2_5": 10.0 + i * 20.0, "pm10": 20.0, "no2": 30.0, "o3": 40.0, "temperature": 20.0, "humidity": 50.0},
            "status": "active"
        }
        for i in range(1, 4)
    ]
    batch_res = processor.process_batch(batch)
    assert batch_res["batch_size"] == 3
    assert batch_res["processed_count"] == 3
    assert "anomaly_count" in batch_res


def test_process_and_persist_writes_partial_openaq_and_publishes_anomaly():
    class FakeDatabase:
        measurements = []
        anomalies = []

        def save_measurement(self, payload, is_clean=True, completeness_score=1.0):
            self.measurements.append((payload, is_clean, completeness_score))
            return 42

        def save_anomaly(self, anomaly, measurement_id=None):
            self.anomalies.append((anomaly, measurement_id))
            return 7

    database = FakeDatabase()
    published = []
    message = {
        "sensor_id": "OPENAQ_3847229",
        "timestamp": "2026-12-25T17:00:00Z",
        "location": {"lat": 34.0, "lon": -6.0},
        "measurements": {"pm2_5": 85.0, "temperature": None},
        "status": "historical",
        "source": "openaq",
    }
    processor = SparkStreamProcessor()
    publish = lambda topic, payload: published.append((topic, payload))

    handled = processor.process_and_persist(message, database, publish)

    assert handled is True
    assert database.measurements[0][0]["measurements"]["pm2_5"] == 85.0
    assert database.measurements[0][0]["measurements"]["pm10"] is None
    assert database.measurements[0][2] == pytest.approx(1 / 6)
    assert [topic for topic, _ in published] == [
        "processed_data",
        "anomalies",
    ]
    assert database.anomalies[0][1] == 42


def test_process_and_persist_sends_invalid_records_to_quarantine():
    published = []
    processor = SparkStreamProcessor()

    handled = processor.process_and_persist(
        {"sensor_id": "broken"},
        database=None,
        publish=lambda topic, payload: published.append((topic, payload)),
    )

    assert handled is True
    assert published[0][0] == "invalid_data"


def test_process_and_persist_quarantines_non_openaq_records():
    class FakeDatabase:
        saves = 0

        def save_measurement(self, *args, **kwargs):
            self.saves += 1
            return 1

    database = FakeDatabase()
    published = []
    simulator_record = {
        "sensor_id": "CAP_001",
        "timestamp": "2026-12-25T17:00:00Z",
        "location": {"lat": 34.0, "lon": -6.0},
        "measurements": {"pm2_5": 12.0},
        "status": "active",
        "source": "simulator",
    }

    handled = SparkStreamProcessor().process_and_persist(
        simulator_record,
        database,
        lambda topic, payload: published.append((topic, payload)),
    )

    assert handled is True
    assert database.saves == 0
    assert published[0][0] == "invalid_data"
    assert "Only OpenAQ sensor" in published[0][1]["quality_report"]["error"]


def test_process_and_persist_skips_duplicate_records():
    class FakeDatabase:
        saves = 0

        def save_measurement(self, *args, **kwargs):
            self.saves += 1
            return 42

        def save_anomaly(self, *args, **kwargs):
            return 7

    message = {
        "sensor_id": "OPENAQ_3847229",
        "timestamp": "2026-12-25T17:00:00Z",
        "location": {"lat": 34.0, "lon": -6.0},
        "measurements": {"pm2_5": 12.0},
        "status": "historical",
        "source": "openaq",
    }
    database = FakeDatabase()
    published = []
    processor = SparkStreamProcessor()
    publish = lambda topic, payload: published.append((topic, payload))

    assert processor.process_and_persist(message, database, publish) is True
    assert processor.process_and_persist(message, database, publish) is False
    assert database.saves == 1
    assert len(published) == 1


def test_process_and_persist_does_not_publish_when_database_fails():
    class FailingDatabase:
        def save_measurement(self, *args, **kwargs):
            return None

    published = []
    processor = SparkStreamProcessor()
    message = {
        "sensor_id": "OPENAQ_3847229",
        "timestamp": "2026-12-25T17:00:00Z",
        "location": {"lat": 34.0, "lon": -6.0},
        "measurements": {"pm2_5": 12.0},
        "status": "historical",
        "source": "openaq",
    }

    with pytest.raises(RuntimeError, match="did not persist"):
        processor.process_and_persist(
            message,
            FailingDatabase(),
            lambda topic, payload: published.append((topic, payload)),
        )

    assert published == []


def test_commit_processed_offset_commits_only_the_processed_record():
    from kafka import TopicPartition
    from kafka.structs import OffsetAndMetadata

    class FakeConsumer:
        offsets = None

        def commit(self, offsets):
            self.offsets = offsets

    class Message:
        topic = "raw_data"
        partition = 2
        offset = 41

    consumer = FakeConsumer()

    commit_processed_offset(consumer, Message())

    assert consumer.offsets == {
        TopicPartition("raw_data", 2): OffsetAndMetadata(42, "")
    }
