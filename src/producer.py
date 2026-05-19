import argparse
import json
import random
import signal
import sys
import time
from typing import Dict, Any

from kafka import KafkaProducer


SENSOR_CONFIG = {
    "temperature": {"unit": "C", "normal": (15.0, 35.0), "anomaly": (35.1, 45.0)},
    "humidity": {"unit": "%", "normal": (30.0, 90.0), "anomaly": (90.1, 95.0)},
    "pressure": {"unit": "hPa", "normal": (990.0, 1030.0), "anomaly": (980.0, 989.9)},
}

STOP_REQUESTED = False


def handle_stop(signum, frame):
    global STOP_REQUESTED
    STOP_REQUESTED = True


def parse_args():
    parser = argparse.ArgumentParser(description="Reliable Kafka producer for IoT sensor events.")
    parser.add_argument("--count", type=int, default=100, help="Number of events to produce.")
    parser.add_argument("--rate", type=float, default=20.0, help="Events per second.")
    parser.add_argument("--source", type=str, default="site-A-rack-12", help="Sensor source identifier.")
    parser.add_argument("--bootstrap-server", type=str, default="localhost:9092", help="Kafka bootstrap server.")
    parser.add_argument("--topic", type=str, default="sensor-events", help="Kafka topic name.")
    return parser.parse_args()


def is_anomaly(sensor: str, value: float) -> bool:
    if sensor == "temperature":
        return value > 35.0
    if sensor == "humidity":
        return value > 90.0
    if sensor == "pressure":
        return value < 990.0 or value > 1030.0
    return False


def generate_event(source: str, anomaly_ratio: float = 0.15) -> Dict[str, Any]:
    sensor = random.choice(list(SENSOR_CONFIG.keys()))
    config = SENSOR_CONFIG[sensor]

    use_anomaly_range = random.random() < anomaly_ratio
    value_range = config["anomaly"] if use_anomaly_range else config["normal"]
    value = round(random.uniform(*value_range), 2)

    return {
        "sensor": sensor,
        "value": value,
        "unit": config["unit"],
        "timestamp": int(time.time() * 1000),
        "source": source,
        "anomaly": is_anomaly(sensor, value),
    }


def build_producer(bootstrap_server: str) -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=bootstrap_server,
        acks="all",
        retries=5,
        max_in_flight_requests_per_connection=1,
        linger_ms=20,
        batch_size=32768,
        key_serializer=lambda key: key.encode("utf-8"),
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
    )


def main():
    args = parse_args()

    if args.count <= 0:
        raise ValueError("--count must be a positive integer.")
    if args.rate <= 0:
        raise ValueError("--rate must be positive.")

    signal.signal(signal.SIGINT, handle_stop)
    signal.signal(signal.SIGTERM, handle_stop)

    producer = build_producer(args.bootstrap_server)
    delay = 1.0 / args.rate

    sent = 0
    anomaly_count = 0

    try:
        for index in range(args.count):
            if STOP_REQUESTED:
                break

            event = generate_event(args.source)
            key = event["sensor"]

            metadata = producer.send(args.topic, key=key, value=event).get(timeout=10)

            sent += 1
            if event["anomaly"]:
                anomaly_count += 1

            print(
                f"[{index + 1:04d}] sensor={key} value={event['value']}{event['unit']} "
                f"anomaly={event['anomaly']} partition={metadata.partition} offset={metadata.offset}"
            )

            time.sleep(delay)

    except Exception as exc:
        print(f"Producer error: {exc}", file=sys.stderr)
        raise
    finally:
        producer.flush()
        producer.close()
        print(f"Done. sent={sent}, anomalies={anomaly_count}")


if __name__ == "__main__":
    main()
