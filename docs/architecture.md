# Architecture

## Overview

The AeroSense platform implements an end-to-end local data engineering pipeline for IoT sensor data.

```text
+-------------------------+
| Python Producer         |
| src/producer.py         |
+-----------+-------------+
            |
            v
+-------------------------+
| Kafka 3-broker cluster  |
| topic: sensor-events    |
+-----------+-------------+
            |
            v
+-------------------------+
| Spark Structured        |
| Streaming pipeline      |
| src/spark_pipeline.py   |
+-----------+-------------+
            |
            v
+-------------------------+
| Local Data Lake         |
| raw / curated /         |
| consumption             |
+-----------+-------------+
            |
            v
+-------------------------+
| Spark SQL Analytics     |
| src/analytics.py        |
+-------------------------+

+-------------------------+
| Flask REST API          |
| api/app.py              |
| - reads Kafka latest    |
| - reads Data Lake stats |
| - publishes readings    |
+-------------------------+
```

## Components

### Kafka

Kafka is used as the real-time ingestion layer. The topic `sensor-events` has 3 partitions and a replication factor of 3. The producer uses the sensor type as the message key, so records of the same sensor type are sent consistently to the same partition in a given topic configuration.

### Producer

`src/producer.py` generates temperature, humidity, and pressure readings. It supports command-line parameters for the number of records, production rate, and source identifier. The Kafka producer is configured with `acks="all"`, `retries=5`, and `max_in_flight_requests_per_connection=1` to improve delivery reliability and preserve ordering per connection.

### Spark Structured Streaming

`src/spark_pipeline.py` reads Kafka messages in streaming mode, parses JSON using an explicit schema, filters physically invalid values, computes an independent `is_anomaly` flag, and writes three Data Lake zones:

- Raw zone: JSON records partitioned by ingestion `year/month/day/hour`.
- Curated zone: cleaned Parquet records partitioned by `sensor_type/year/month/day`.
- Consumption zone: 5-minute window aggregates partitioned by `sensor_type`.

Separate checkpoints are used for the raw, curated, and consumption sinks.

### Data Lake

The local Data Lake is stored under `/tmp/datalake`:

```text
/tmp/datalake/
|-- raw/source=kafka/topic=sensor-events/year=.../month=.../day=.../hour=...
|-- curated/domain=iot/sensor_type=.../year=.../month=.../day=...
`-- consumption/use_case=sensor_averages/sensor_type=...
```

### Analytics

`src/analytics.py` reads the curated zone with Spark SQL and produces:

- top anomaly hours,
- sensor-level statistics,
- daily temperature evolution,
- partition pruning timing comparison.

The results are written to `outputs/analytics/` as CSV files and summarized in `docs/analytics.md`.

### REST API

The Flask API exposes:

- `GET /api/v1/health`
- `GET /api/v1/sensors`
- `GET /api/v1/sensors/<type>/latest`
- `GET /api/v1/sensors/<type>/stats?days=N`
- `GET /api/v1/anomalies?sensor=<type>&limit=N`
- `POST /api/v1/readings`

The API uses JSON response envelopes for both success and error responses. It validates sensor types, numeric values, query parameters, and returns specific HTTP status codes such as 400, 404, 405, 422, and 503.
