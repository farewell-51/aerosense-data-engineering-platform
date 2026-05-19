import time
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    avg,
    col,
    count,
    hour,
    max as spark_max,
    min as spark_min,
    round as spark_round,
    stddev,
    sum as spark_sum,
    to_date,
    when,
)


DATA_LAKE = "/tmp/datalake"
CURATED_PATH = f"{DATA_LAKE}/curated/domain=iot"
OUTPUT_DIR = Path("outputs/analytics")
DOC_PATH = Path("docs/analytics.md")


def build_spark() -> SparkSession:
    return (
        SparkSession.builder.appName("AeroSenseAnalytics")
        .config("spark.sql.shuffle.partitions", "3")
        .getOrCreate()
    )


def write_single_csv(df, output_path: Path):
    tmp_path = output_path.with_suffix("")
    (
        df.coalesce(1)
        .write.mode("overwrite")
        .option("header", "true")
        .csv(str(tmp_path))
    )

    part_files = list(tmp_path.glob("part-*.csv"))
    if not part_files:
        raise RuntimeError(f"No CSV part file written for {output_path}")

    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(part_files[0].read_text(), encoding="utf-8")


def main():
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    DOC_PATH.parent.mkdir(parents=True, exist_ok=True)

    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    df = spark.read.parquet(CURATED_PATH)
    df.createOrReplaceTempView("sensor_curated")

    print("Schema of curated zone:")
    df.printSchema()

    total_rows = df.count()
    sensor_count = df.select("sensor_type").distinct().count()
    print(f"Curated records: {total_rows}")
    print(f"Sensor types: {sensor_count}")

    print("\nQuery 1: top 5 hours with highest anomaly count")
    top_hours = spark.sql(
        """
        SELECT
            year,
            month,
            day,
            hour(event_time) AS hour,
            SUM(CASE WHEN is_anomaly THEN 1 ELSE 0 END) AS anomaly_count,
            COUNT(*) AS total_count
        FROM sensor_curated
        GROUP BY year, month, day, hour(event_time)
        ORDER BY anomaly_count DESC, total_count DESC
        LIMIT 5
        """
    )
    top_hours.show(truncate=False)
    write_single_csv(top_hours, OUTPUT_DIR / "top_anomaly_hours.csv")

    print("\nQuery 2: sensor-level statistics")
    sensor_summary = (
        df.groupBy("sensor_type")
        .agg(
            spark_round(avg("value"), 2).alias("mean_value"),
            spark_min("value").alias("min_value"),
            spark_max("value").alias("max_value"),
            spark_round(stddev("value"), 2).alias("stddev_value"),
            count("*").alias("total_count"),
            spark_sum(when(col("is_anomaly"), 1).otherwise(0)).alias("anomaly_count"),
        )
        .withColumn(
            "anomaly_rate_pct",
            spark_round(col("anomaly_count") * 100.0 / col("total_count"), 2),
        )
        .orderBy("sensor_type")
    )
    sensor_summary.show(truncate=False)
    write_single_csv(sensor_summary, OUTPUT_DIR / "sensor_summary.csv")

    print("\nQuery 3: daily temperature evolution")
    temperature_daily = (
        df.filter(col("sensor_type") == "temperature")
        .withColumn("event_date", to_date(col("event_time")))
        .groupBy("event_date")
        .agg(
            spark_round(avg("value"), 2).alias("mean_temperature"),
            spark_sum(when(col("is_anomaly"), 1).otherwise(0)).alias("anomaly_count"),
            count("*").alias("total_count"),
        )
        .orderBy("event_date")
    )
    temperature_daily.show(truncate=False)
    write_single_csv(temperature_daily, OUTPUT_DIR / "temperature_daily.csv")

    print("\nQuery 4: partition pruning demonstration")

    full_start = time.perf_counter()
    full_count = df.count()
    full_time = time.perf_counter() - full_start

    prune_start = time.perf_counter()
    pruned_count = df.filter(
        (col("sensor_type") == "temperature")
        & (col("year") == 2026)
        & (col("month") == 5)
    ).count()
    pruned_time = time.perf_counter() - prune_start

    speedup = full_time / pruned_time if pruned_time > 0 else 0.0

    print(f"Full scan count: {full_count}")
    print(f"Full scan time: {full_time:.4f} seconds")
    print(f"Pruned scan count: {pruned_count}")
    print(f"Pruned scan time: {pruned_time:.4f} seconds")
    print(f"Partition pruning speedup: {speedup:.2f}x")

    pruning_df = spark.createDataFrame(
        [
            (
                full_count,
                round(full_time, 4),
                pruned_count,
                round(pruned_time, 4),
                round(speedup, 2),
            )
        ],
        [
            "full_count",
            "full_time_seconds",
            "pruned_count",
            "pruned_time_seconds",
            "speedup_factor",
        ],
    )
    write_single_csv(pruning_df, OUTPUT_DIR / "partition_pruning.csv")

    DOC_PATH.write_text(
        f"""# Analytics Results

## Input

The analytical queries read the curated Parquet zone:

`{CURATED_PATH}`

Total curated records: `{total_rows}`
Distinct sensor types: `{sensor_count}`

## Queries implemented

1. Top 5 hours with the highest number of anomalies, all sensors combined.
2. Sensor-level statistics: mean, min, max, standard deviation, and anomaly rate.
3. Daily evolution of mean value and anomaly count for the temperature sensor.
4. Partition pruning demonstration using a full scan and a filtered scan on partition columns.

## Partition pruning result

- Full scan count: `{full_count}`
- Full scan time: `{full_time:.4f}` seconds
- Pruned scan count: `{pruned_count}`
- Pruned scan time: `{pruned_time:.4f}` seconds
- Speedup factor: `{speedup:.2f}x`

The filtered query uses partition columns `sensor_type`, `year`, and `month`. This allows
Spark to skip irrelevant partition directories and read less data than a full scan.
""",
        encoding="utf-8",
    )

    spark.stop()
    print("\nAnalytics completed.")
    print("CSV files written to outputs/analytics/")
    print("Documentation written to docs/analytics.md")


if __name__ == "__main__":
    main()
