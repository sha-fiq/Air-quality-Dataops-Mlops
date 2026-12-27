#!/usr/bin/env python3
"""
Apache Spark Structured Streaming Pipeline
Air Quality Monitoring – Real-Time Anomaly Detection Platform

Processes high-velocity sensor streams from Apache Kafka:
1. Ingests raw JSON stream from topic `raw_data`
2. Applies schema deserialization and watermarking
3. Executes data validation, cleaning, and rolling statistics
4. Applies business rule anomaly heuristics
5. Splits stream into:
   - `processed_data` (clean telemetry) -> Kafka & PostgreSQL
   - `anomalies` (critical events) -> Kafka & PostgreSQL
"""

import os
import sys
import json
import logging
from typing import Optional, Dict, Any, List
from dotenv import load_dotenv

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
from processing.data_cleaning import DataCleaner
from processing.anomaly_rules import AnomalyRulesEngine

load_dotenv()

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("SparkStreaming")

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC_RAW = os.getenv("KAFKA_TOPIC_RAW", "raw_data")
TOPIC_PROCESSED = os.getenv("KAFKA_TOPIC_PROCESSED", "processed_data")
TOPIC_ANOMALIES = os.getenv("KAFKA_TOPIC_ANOMALIES", "anomalies")
TOPIC_INVALID = os.getenv("KAFKA_TOPIC_INVALID", "invalid_data")


def commit_processed_offset(consumer: Any, message: Any) -> None:
    """Commit only the specific record whose processing has completed."""
    from kafka import TopicPartition
    from kafka.structs import OffsetAndMetadata

    consumer.commit({
        TopicPartition(message.topic, message.partition):
            OffsetAndMetadata(message.offset + 1, "")
    })


class SparkStreamProcessor:
    """
    Coordinates streaming ETL logic for IoT air quality telemetry.
    Supports PySpark Structured Streaming as well as lightweight Python stream processing.
    """

    def __init__(self, bootstrap_servers: str = KAFKA_BOOTSTRAP):
        self.bootstrap_servers = bootstrap_servers
        self.cleaner = DataCleaner()
        self.anomaly_engine = AnomalyRulesEngine()

    def process_message(self, raw_message: Dict[str, Any]) -> Dict[str, Any]:
        """
        Executes end-to-end cleaning and anomaly detection on a single message.
        """
        cleaned_payload, quality_report = self.cleaner.clean_record(raw_message)
        anomalies = self.anomaly_engine.evaluate(cleaned_payload)

        return {
            "processed_record": cleaned_payload,
            "quality_report": quality_report,
            "anomalies": anomalies,
            "has_anomaly": len(anomalies) > 0
        }

    def process_batch(self, messages: List[Dict[str, Any]]) -> Dict[str, Any]:
        """Processes a micro-batch of streaming messages."""
        processed = []
        all_anomalies = []

        for msg in messages:
            res = self.process_message(msg)
            processed.append(res["processed_record"])
            if res["has_anomaly"]:
                all_anomalies.extend(res["anomalies"])

        return {
            "batch_size": len(messages),
            "processed_count": len(processed),
            "anomaly_count": len(all_anomalies),
            "processed_records": processed,
            "anomalies": all_anomalies
        }

    def process_and_persist(
        self,
        raw_message: Dict[str, Any],
        database: Any,
        publish: Any,
    ) -> bool:
        """Persist OpenAQ messages and quarantine records from other sources."""
        expected_sensor_id = (
            f"OPENAQ_{os.getenv('OPENAQ_LOCATION_ID', '3847229')}"
        )
        if (
            raw_message.get("source") != "openaq"
            or raw_message.get("sensor_id") != expected_sensor_id
        ):
            publish(TOPIC_INVALID, {
                "raw_record": raw_message,
                "quality_report": {
                    "error": (
                        f"Only OpenAQ sensor {expected_sensor_id} is accepted."
                    ),
                },
            })
            return True

        result = self.process_message(raw_message)
        quality_report = result["quality_report"]

        if quality_report.get("error"):
            publish(TOPIC_INVALID, {
                "raw_record": raw_message,
                "quality_report": quality_report,
            })
            return True
        if quality_report.get("is_duplicate"):
            logger.info(
                "Skipping duplicate telemetry from %s at %s",
                raw_message.get("sensor_id"),
                raw_message.get("timestamp"),
            )
            return False

        measurement_id = database.save_measurement(
            result["processed_record"],
            is_clean=quality_report["is_clean"],
            completeness_score=quality_report["completeness_score"],
        )
        if measurement_id is None:
            raise RuntimeError("PostgreSQL did not persist the measurement.")

        processed_record = {
            **result["processed_record"],
            "measurement_id": measurement_id,
            "quality_report": quality_report,
        }
        publish(TOPIC_PROCESSED, processed_record)

        for anomaly in result["anomalies"]:
            anomaly_id = database.save_anomaly(anomaly, measurement_id)
            if anomaly_id is None:
                raise RuntimeError(
                    f"PostgreSQL did not persist anomaly {anomaly['anomaly_type']}."
                )
            publish(
                TOPIC_ANOMALIES,
                {**anomaly, "id": anomaly_id, "measurement_id": measurement_id},
            )

        return True

    def get_spark_streaming_query(self):
        """
        Builds the PySpark Structured Streaming DataFrame DAG when PySpark is available.
        """
        try:
            from pyspark.sql import SparkSession
            from pyspark.sql.functions import from_json, col, current_timestamp
            from pyspark.sql.types import (
                StructType, StructField, StringType, DoubleType, TimestampType
            )

            spark = SparkSession.builder \
                .appName("AirQualitySparkStreaming") \
                .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0") \
                .getOrCreate()

            schema = StructType([
                StructField("sensor_id", StringType(), False),
                StructField("timestamp", StringType(), False),
                StructField("location", StructType([
                    StructField("lat", DoubleType(), True),
                    StructField("lon", DoubleType(), True)
                ])),
                StructField("measurements", StructType([
                    StructField("pm2_5", DoubleType(), True),
                    StructField("pm10", DoubleType(), True),
                    StructField("no2", DoubleType(), True),
                    StructField("o3", DoubleType(), True),
                    StructField("temperature", DoubleType(), True),
                    StructField("humidity", DoubleType(), True)
                ])),
                StructField("status", StringType(), True)
            ])

            raw_df = spark.readStream \
                .format("kafka") \
                .option("kafka.bootstrap.servers", self.bootstrap_servers) \
                .option("subscribe", TOPIC_RAW) \
                .option("startingOffsets", "latest") \
                .load()

            parsed_df = raw_df.selectExpr("CAST(value AS STRING) as json_str") \
                .select(from_json(col("json_str"), schema).alias("data")) \
                .select("data.*")

            return parsed_df
        except ImportError:
            logger.info("PySpark library not installed in current environment. Using Python streaming engine.")
            return None


def run_kafka_pipeline() -> None:
    """Consume raw telemetry and commit each offset after durable processing."""
    from kafka import KafkaConsumer, KafkaProducer
    from database.connection import db

    consumer = KafkaConsumer(
        TOPIC_RAW,
        bootstrap_servers=KAFKA_BOOTSTRAP.split(","),
        group_id=os.getenv("KAFKA_CONSUMER_GROUP", "air-quality-stream-processor"),
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        value_deserializer=lambda value: json.loads(value.decode("utf-8")),
    )
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP.split(","),
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
        key_serializer=lambda key: key.encode("utf-8") if key else None,
        acks="all",
    )
    processor = SparkStreamProcessor()

    def publish(topic: str, payload: Dict[str, Any]) -> None:
        future = producer.send(
            topic,
            key=payload.get("sensor_id"),
            value=payload,
        )
        producer.flush()
        future.get(timeout=10)

    logger.info(
        "Consuming %s and publishing processed records to %s and %s",
        TOPIC_RAW,
        TOPIC_PROCESSED,
        TOPIC_ANOMALIES,
    )
    try:
        for message in consumer:
            processor.process_and_persist(message.value, db, publish)
            commit_processed_offset(consumer, message)
    finally:
        consumer.close()
        producer.close()


if __name__ == "__main__":
    run_kafka_pipeline()
