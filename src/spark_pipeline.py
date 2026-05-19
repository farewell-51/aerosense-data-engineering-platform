from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    current_timestamp,
    dayofmonth,
    from_json,
    from_unixtime,
    hour,
    lit,
    max as spark_max,
    mean,
    min as spark_min,
    month,
    sum as spark_sum,
    to_json,
    struct,
    when,
    window,
    year,
)
from pyspark.sql.types import BooleanType, DoubleType, LongType, StringType, StructField, StructType


KAFKA_BOOTSTRAP = "localhost:9092"
TOPIC = "sensor-events"
DATA_LAKE = "/tmp/datalake"
CHECKPOINT = "/tmp/aerosense-checkpoints"


EVENT_SCHEMA = StructType(
    [
        StructField("sensor", StringType(), False),
        StructField("value", DoubleType(), False),
        StructField("unit", StringType(), False),
        StructField("timestamp", LongType(), False),
        StructField("source", StringType(), True),
        StructField("anomaly", BooleanType(), True),
    ]
)


def build_spark() -> SparkSession:
    return (
        SparkSession.builder.appName("AeroSenseSensorPipeline")
        .config("spark.sql.shuffle.partitions", "3")
        .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true")
        .getOrCreate()
    )


def is_physically_valid():
    return (
        ((col("sensor_type") == "temperature") & col("value").between(-20.0, 60.0))
        | ((col("sensor_type") == "humidity") & col("value").between(0.0, 100.0))
        | ((col("sensor_type") == "pressure") & col("value").between(900.0, 1100.0))
    )


def add_anomaly_flag(df):
    return df.withColumn(
        "is_anomaly",
        when((col("sensor_type") == "temperature") & (col("value") > 35.0), True)
        .when((col("sensor_type") == "humidity") & (col("value") > 90.0), True)
        .when(
            (col("sensor_type") == "pressure")
            & ((col("value") < 990.0) | (col("value") > 1030.0)),
            True,
        )
        .otherwise(False),
    )


def main():
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    kafka_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")
        .load()
    )

    raw_df = (
        kafka_df.select(
            col("key").cast("string").alias("message_key"),
            col("value").cast("string").alias("raw_json"),
            col("topic"),
            col("partition"),
            col("offset"),
            col("timestamp").alias("kafka_timestamp"),
            current_timestamp().alias("ingestion_time"),
        )
        .withColumn("year", year(col("ingestion_time")))
        .withColumn("month", month(col("ingestion_time")))
        .withColumn("day", dayofmonth(col("ingestion_time")))
        .withColumn("hour", hour(col("ingestion_time")))
    )

    parsed_df = (
        kafka_df.select(
            col("value").cast("string").alias("raw_json"),
            col("partition"),
            col("offset"),
            col("timestamp").alias("kafka_timestamp"),
        )
        .withColumn("parsed", from_json(col("raw_json"), EVENT_SCHEMA))
        .filter(col("parsed").isNotNull())
        .select(
            col("parsed.sensor").alias("sensor_type"),
            col("parsed.value").alias("value"),
            col("parsed.unit").alias("unit"),
            col("parsed.timestamp").alias("event_timestamp_ms"),
            col("parsed.source").alias("source"),
            col("parsed.anomaly").alias("producer_anomaly"),
            col("partition"),
            col("offset"),
            col("kafka_timestamp"),
        )
        .withColumn("event_time", from_unixtime(col("event_timestamp_ms") / 1000).cast("timestamp"))
        .filter(col("sensor_type").isin("temperature", "humidity", "pressure"))
        .filter(is_physically_valid())
    )

    curated_df = (
        add_anomaly_flag(parsed_df)
        .withColumn("year", year(col("event_time")))
        .withColumn("month", month(col("event_time")))
        .withColumn("day", dayofmonth(col("event_time")))
    )

    aggregate_df = (
        curated_df.withWatermark("event_time", "2 minutes")
        .groupBy(window(col("event_time"), "5 minutes"), col("sensor_type"))
        .agg(
            mean("value").alias("avg_value"),
            spark_min("value").alias("min_value"),
            spark_max("value").alias("max_value"),
            spark_sum(when(col("is_anomaly"), 1).otherwise(0)).alias("anomaly_count"),
            spark_sum(lit(1)).alias("observation_count"),
        )
        .select(
            col("sensor_type"),
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            col("avg_value"),
            col("min_value"),
            col("max_value"),
            col("anomaly_count"),
            col("observation_count"),
        )
    )

    raw_query = (
        raw_df.writeStream.format("json")
        .option("path", f"{DATA_LAKE}/raw/source=kafka/topic=sensor-events")
        .option("checkpointLocation", f"{CHECKPOINT}/raw")
        .partitionBy("year", "month", "day", "hour")
        .outputMode("append")
        .start()
    )

    curated_query = (
        curated_df.writeStream.format("parquet")
        .option("path", f"{DATA_LAKE}/curated/domain=iot")
        .option("checkpointLocation", f"{CHECKPOINT}/curated")
        .option("compression", "snappy")
        .partitionBy("sensor_type", "year", "month", "day")
        .outputMode("append")
        .start()
    )

    consumption_query = (
        aggregate_df.writeStream.format("parquet")
        .option("path", f"{DATA_LAKE}/consumption/use_case=sensor_averages")
        .option("checkpointLocation", f"{CHECKPOINT}/consumption")
        .option("compression", "snappy")
        .partitionBy("sensor_type")
        .outputMode("append")
        .start()
    )

    print("AeroSense Spark pipeline is running.")
    print(f"Raw zone: {DATA_LAKE}/raw/source=kafka/topic=sensor-events")
    print(f"Curated zone: {DATA_LAKE}/curated/domain=iot")
    print(f"Consumption zone: {DATA_LAKE}/consumption/use_case=sensor_averages")
    print("Press Ctrl+C to stop after data has been written.")

    spark.streams.awaitAnyTermination()

    raw_query.stop()
    curated_query.stop()
    consumption_query.stop()


if __name__ == "__main__":
    main()
