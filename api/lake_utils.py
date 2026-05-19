from typing import List, Optional

from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, col, count, desc, sum as spark_sum, to_date, when


CURATED_PATH = "/tmp/datalake/curated/domain=iot"
CONSUMPTION_PATH = "/tmp/datalake/consumption/use_case=sensor_averages"


def build_spark(app_name: str) -> SparkSession:
    return (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.shuffle.partitions", "3")
        .getOrCreate()
    )


def daily_stats(sensor_type: str, days: int) -> List[dict]:
    spark = build_spark("AeroSenseApiStats")
    spark.sparkContext.setLogLevel("ERROR")

    try:
        df = spark.read.parquet(CURATED_PATH)

        result = (
            df.filter(col("sensor_type") == sensor_type)
            .withColumn("event_date", to_date(col("event_time")))
            .groupBy("event_date")
            .agg(
                avg("value").alias("avg_value"),
                spark_sum(when(col("is_anomaly"), 1).otherwise(0)).alias("anomaly_count"),
                count("*").alias("record_count"),
            )
            .orderBy(desc("event_date"))
            .limit(days)
        )

        rows = []
        for row in result.collect():
            rows.append(
                {
                    "date": str(row["event_date"]),
                    "avg_value": round(float(row["avg_value"]), 2),
                    "anomaly_count": int(row["anomaly_count"] or 0),
                    "record_count": int(row["record_count"]),
                }
            )
        return rows
    finally:
        spark.stop()


def recent_anomalies(sensor_type: Optional[str], limit: int) -> List[dict]:
    spark = build_spark("AeroSenseApiAnomalies")
    spark.sparkContext.setLogLevel("ERROR")

    try:
        df = spark.read.parquet(CURATED_PATH).filter(col("is_anomaly") == True)

        if sensor_type:
            df = df.filter(col("sensor_type") == sensor_type)

        result = df.orderBy(desc("event_time")).limit(limit)

        rows = []
        for row in result.collect():
            rows.append(
                {
                    "sensor": row["sensor_type"],
                    "value": float(row["value"]),
                    "unit": row["unit"],
                    "timestamp": str(row["event_time"]),
                    "source": row["source"],
                    "partition": int(row["partition"]),
                    "offset": int(row["offset"]),
                }
            )
        return rows
    finally:
        spark.stop()
