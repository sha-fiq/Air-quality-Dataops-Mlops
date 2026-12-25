"""One-time publisher for recent OpenAQ history."""

import logging
import os

from dotenv import load_dotenv

from ingestion.kafka_producer import AirQualityKafkaProducer
from ingestion.openaq_client import OpenAQClient

load_dotenv()
logger = logging.getLogger("OpenAQBackfill")


def main() -> int:
    days = int(os.getenv("OPENAQ_BACKFILL_DAYS", "90"))
    client = OpenAQClient()
    producer = AirQualityKafkaProducer(client_id="openaq-history-backfill")
    if producer.producer is None:
        raise RuntimeError("Kafka is unavailable; OpenAQ history was not published.")

    try:
        readings = client.fetch_history(days=days)
        if not readings:
            raise RuntimeError(
                f"OpenAQ returned no supported readings for the last {days} days."
            )
        for reading in readings:
            if not producer.publish(reading):
                raise RuntimeError(
                    f"Failed to publish OpenAQ history at {reading['timestamp']}."
                )
        logger.info(
            "Published %s historical readings from OpenAQ location %s",
            len(readings),
            client.location_id,
        )
        return len(readings)
    finally:
        producer.producer.close()


if __name__ == "__main__":
    main()
