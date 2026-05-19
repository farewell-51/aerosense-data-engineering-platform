# Analytics Results

## Input

The analytical queries read the curated Parquet zone:

`/tmp/datalake/curated/domain=iot`

Total curated records: `940`
Distinct sensor types: `3`

## Queries implemented

1. Top 5 hours with the highest number of anomalies, all sensors combined.
2. Sensor-level statistics: mean, min, max, standard deviation, and anomaly rate.
3. Daily evolution of mean value and anomaly count for the temperature sensor.
4. Partition pruning demonstration using a full scan and a filtered scan on partition columns.

## Partition pruning result

- Full scan count: `940`
- Full scan time: `0.1063` seconds
- Pruned scan count: `410`
- Pruned scan time: `0.0693` seconds
- Speedup factor: `1.53x`

The filtered query uses partition columns `sensor_type`, `year`, and `month`. This allows
Spark to skip irrelevant partition directories and read less data than a full scan.
