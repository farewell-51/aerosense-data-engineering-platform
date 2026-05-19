# AeroSense Data Engineering Platform

## Overview

This project implements an end-to-end local data engineering platform for AeroSense IoT sensor data. It covers event generation, Kafka ingestion, Spark Structured Streaming processing, local Data Lake storage, Spark SQL analytics, and REST API exposure.

The platform processes three sensor types:

- temperature, unit C
- humidity, unit %
- pressure, unit hPa

Each message follows this JSON structure:

```json
{
  "sensor": "temperature",
  "value": 27.45,
  "unit": "C",
  "timestamp": 1737543600000,
  "source": "site-A-rack-12",
  "anomaly": false
}
```

## Architecture

```text
Producer -> Kafka topic sensor-events -> Spark Structured Streaming
         -> Data Lake raw / curated / consumption -> Spark SQL analytics
         -> Flask REST API for latest readings, statistics, anomalies, and writes
```

More details are provided in `docs/architecture.md`.

## Prerequisites

- Docker and Docker Compose v2
- Python 3.9 or later
- Java runtime compatible with PySpark
- Local Kafka cluster based on the provided `docker-compose.yml`

## Installation

Create and activate the Python environment:

```bash
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```

Start Kafka:

```bash
docker compose up -d
docker compose ps
```

Create or verify the Kafka topic:

```bash
docker exec kafka1 kafka-topics \
  --bootstrap-server kafka1:29092 \
  --create \
  --if-not-exists \
  --topic sensor-events \
  --partitions 3 \
  --replication-factor 3 \
  --config min.insync.replicas=2

docker exec kafka1 kafka-topics \
  --bootstrap-server kafka1:29092 \
  --describe \
  --topic sensor-events
```

## Execution

### 1. Produce sensor events

```bash
python src/producer.py --count 300 --rate 50 --source site-C-rack-07
```

### 2. Run the Spark streaming pipeline

```bash
rm -rf /tmp/datalake /tmp/aerosense-checkpoints

spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \
  src/spark_pipeline.py
```

Run the producer again while the Spark job is active. Stop the Spark job with `Ctrl+C` after files have been written.

### 3. Verify the Data Lake

```bash
find /tmp/datalake/raw/source=kafka/topic=sensor-events -type f | head
find /tmp/datalake/curated/domain=iot -type f | head
find /tmp/datalake/consumption/use_case=sensor_averages -type f | head
```

### 4. Run analytics

```bash
python src/analytics.py
```

CSV outputs are written to:

```text
outputs/analytics/
```

### 5. Start the API

```bash
cd api
python app.py
```

The API runs on:

```text
http://localhost:5050
```

### 6. Test the API

From the project root:

```bash
tests/test_curl_commands.sh
```

## REST API Endpoints

| Method | URL | Purpose |
|---|---|---|
| GET | `/api/v1/health` | Health check |
| GET | `/api/v1/sensors` | List supported sensor types |
| GET | `/api/v1/sensors/<type>/latest` | Latest Kafka reading |
| GET | `/api/v1/sensors/<type>/stats?days=N` | Daily statistics from Parquet |
| GET | `/api/v1/anomalies?sensor=<type>&limit=N` | Recent anomalies |
| POST | `/api/v1/readings` | Publish a reading to Kafka |

## Technical Choices

### Curated zone partitioning

The curated zone is partitioned by `sensor_type/year/month/day`. This matches the most common analytical filters: selecting a sensor type and restricting the date range. It also avoids high-cardinality fields such as source or individual sensor IDs, which would create many small files and excessive metadata.

### Spark output modes

The raw and curated sinks use `append` mode because each valid event is written once as a new immutable record. The consumption sink also uses `append` mode with watermarking, so Spark only outputs finalized windowed aggregates after late data handling is complete. This avoids repeated rewrites of the same aggregate files.

### Replication factor and min.insync.replicas

The Kafka topic uses replication factor 3 and `min.insync.replicas=2`. This allows the topic to remain available after one broker failure while still requiring more than one in-sync replica for reliable writes. A replication factor of 1 would be simpler but would not provide fault tolerance.

### Event time versus ingestion time

The raw zone is partitioned by ingestion time because it represents the arrival log as received by the platform. The curated zone uses event time because analytical queries should reflect when the sensor measurement happened. This distinction keeps operational ingestion evidence separate from business-time analysis.

### Delivery semantics

The platform targets at-least-once delivery. The producer uses `acks="all"` and retries, and Spark uses checkpoints to recover streaming progress. The limitation is that retries or recovery can still create duplicates in some failure scenarios. A production design would add deterministic event IDs and deduplication for stronger exactly-once behavior.

## Results

The analytical run produced 940 curated records and three sensor types. The partition pruning test showed:

- Full scan count: 940
- Pruned scan count: 410
- Full scan time: 0.1063 seconds
- Pruned scan time: 0.0693 seconds
- Speedup factor: 1.53x

The API tests returned successful responses for health, sensors, latest reading, stats, anomalies, and POST reading. Error tests also returned structured JSON responses for invalid query parameters, semantic validation errors, and method-not-allowed requests.

## Limitations and Improvements

This implementation runs locally and uses `/tmp/datalake` and `/tmp/aerosense-checkpoints`, so it is suitable for a practical assessment but not for production persistence. The API starts a Spark session for Data Lake queries, which is acceptable for a small local dataset but inefficient for high request volume. With two extra days, the next improvements would be adding automated integration tests, introducing deterministic event IDs for deduplication, compacting Data Lake files, adding a quarantine zone for anomalies, and improving API performance with cached aggregate reads.

## Documentation

- `docs/architecture.md`: platform architecture
- `docs/fault_tolerance.md`: Kafka broker failure and recovery test
- `docs/analytics.md`: Spark SQL query results and pruning result
- `docs/reflection.md`: reflection answers
