# Reflection Questions

## 1. Pipeline crash after raw write but before curated write

If the pipeline writes a record to the raw zone and then crashes before writing to the curated zone, the raw data lake contains the event but the cleaned analytical layer is temporarily incomplete. This creates a consistency gap between the raw and curated zones. In this project, each sink has its own checkpoint directory, which helps Spark resume each output stream from its own committed progress. However, because the three sinks are independent, they are not a single atomic transaction. A stronger design would use idempotent writes, deterministic deduplication keys, and recovery logic that can rebuild curated and consumption zones from the raw zone.

## 2. Bottlenecks at 50,000 messages per second

At 50,000 messages per second, the first bottlenecks would likely be Kafka partition throughput, producer batching, local disk I/O, and Spark micro-batch processing. The current local configuration only uses three partitions, which limits parallelism. To fix this, the topic would need more partitions, producers would need careful batching and compression, Spark would need more executors or cores, and the Data Lake should avoid many small files. Monitoring consumer lag and Spark batch duration would be the first operational checks.

## 3. Kafka as source of truth versus Parquet Data Lake

Kafka is appropriate as a short-term source of truth for recent streaming data because it provides ordered logs, replay by offset, and real-time ingestion. However, Kafka retention is usually limited and storage is more expensive for long historical analysis. A Parquet Data Lake is better for long-term storage, analytical queries, compression, partition pruning, and batch processing. Kafka should be preferred for real-time replay and operational event transport, while Parquet should be preferred for historical reporting, BI, and cost-efficient long-term storage.

## 4. Broken sensor producing aberrant values for two hours

The architecture detects aberrant readings through the Spark anomaly rule: temperature above 35 C, humidity above 90%, or pressure below 990 hPa or above 1030 hPa. The pipeline keeps these points in the curated data with an `is_anomaly` flag instead of deleting them. This allows analysts to isolate abnormal records using filters while preserving the original evidence. A production improvement would add a quarantine zone for suspicious sensor periods and an alerting rule when the anomaly rate for one source remains high for a sustained time window.

## 5. Adding a new sensor type co2

To add a `co2` sensor type, the allowed sensor list and generation rules must be updated in `src/producer.py`. The Spark schema can remain the same, but `src/spark_pipeline.py` must add `co2` to the accepted sensor list, define physical plausibility limits, and add an anomaly threshold. The API files must also be updated: `api/app.py` should allow `co2` and validate its unit, and `api/lake_utils.py` will work as long as the curated data contains the new `sensor_type`. The documentation and curl tests should be updated with one example request for `co2`.
