import json
import time
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_timestamp, window
from pyspark.sql.types import StructType, StructField, StringType

spark = (
    SparkSession.builder
    .appName("LateEventWatermarkTest")
    .master("local[*]")
    .config("spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.6")
    .config("spark.sql.shuffle.partitions", "2")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

schema = StructType([
    StructField("device_id", StringType(), True),
    StructField("event_time", StringType(), True)
])

source = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "late_test_events")
    .option("startingOffsets", "latest")
    .load()
)

events = (
    source.select(
        from_json(col("value").cast("string"), schema).alias("data")
    )
    .select(
        col("data.device_id").alias("device_id"),
        to_timestamp(col("data.event_time")).alias("event_time")
    )
    .withWatermark("event_time", "10 minutes")
)

counts = (
    events.groupBy(
        window(col("event_time"), "5 minutes"),
        col("device_id")
    )
    .count()
)

query = (
    counts.writeStream
    .format("console")
    .outputMode("append")
    .option("truncate", "false")
    .option("checkpointLocation",
            "advanced_spark_lab/checkpoints/late_test")
    .trigger(processingTime="2 seconds")
    .start()
)

print("Late-event test running. Waiting for producer events...")
for _ in range(12):
    time.sleep(5)
    for progress in query.recentProgress:
        print(
            "WATERMARK:", progress.get("eventTime", {}).get("watermark"),
            "| STATE:", progress.get("stateOperators", [])
        )

query.stop()
spark.stop()
print("Late-event test finished.")
