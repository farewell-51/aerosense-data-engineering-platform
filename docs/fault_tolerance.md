# Kafka Fault Tolerance Test

## Objective

The objective of this test is to verify that the `sensor-events` topic remains available when one Kafka broker fails. The topic is configured with 3 partitions, replication factor 3, and `min.insync.replicas=2`.

## Topic configuration before failure

Before stopping `kafka1`, the topic had three partitions and each partition had replicas on brokers 1, 2, and 3.

Observed leader distribution before failure:

- Partition 0: Leader 1, ISR 1,2,3
- Partition 1: Leader 1, ISR 1,2,3
- Partition 2: Leader 1, ISR 1,2,3

## Failure test

The broker `kafka1` was stopped with:

```bash
docker stop kafka1
