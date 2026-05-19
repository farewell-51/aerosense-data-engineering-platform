import json
import time
from typing import Dict, Optional

from kafka import KafkaConsumer, KafkaProducer


BOOTSTRAP_SERVER = "localhost:9092"
TOPIC = "sensor-events"


def parse_message(value: bytes) -> Optional[Dict]:
    try:
        return json.loads(value.decode("utf-8"))
    except Exception:
        return None


def latest_reading(sensor_type: str, max_records: int = 500) -> Optional[Dict]:
    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=BOOTSTRAP_SERVER,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        consumer_timeout_ms=3000,
        value_deserializer=lambda value: value,
        key_deserializer=lambda key: key.decode("utf-8") if key else None,
    )

    latest = None
    seen = 0

    try:
        for msg in consumer:
            seen += 1
            event = parse_message(msg.value)
            if event and event.get("sensor") == sensor_type:
                event["partition"] = msg.partition
                event["offset"] = msg.offset
                latest = event

            if seen >= max_records:
                break
    finally:
        consumer.close()

    return latest


def publish_reading(reading: Dict) -> Dict:
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVER,
        acks="all",
        retries=5,
        max_in_flight_requests_per_connection=1,
        linger_ms=20,
        batch_size=32768,
        key_serializer=lambda key: key.encode("utf-8"),
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
    )

    try:
        if "timestamp" not in reading:
            reading["timestamp"] = int(time.time() * 1000)
        if "source" not in reading:
            reading["source"] = "api-v1"
        if "anomaly" not in reading:
            reading["anomaly"] = False

        metadata = producer.send(
            TOPIC,
            key=reading["sensor"],
            value=reading,
        ).get(timeout=10)

        producer.flush()

        return {
            "partition": metadata.partition,
            "offset": metadata.offset,
            "reading": reading,
        }
    finally:
        producer.close()
