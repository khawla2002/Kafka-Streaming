from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    from_json,
    to_timestamp,
    window,
    session_window,
    when,
    concat_ws,
    lit,
    trim,
    lower
)
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType
)

# =====================================================
# 1. SPARK SESSION
# =====================================================

spark = (
    SparkSession.builder
    .appName("AdvancedSparkStructuredStreaming")
    .master("local[*]")
    .config(
        "spark.jars.packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.6"
    )
    .config("spark.sql.shuffle.partitions", "2")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

print("Advanced Spark Structured Streaming started.")

# =====================================================
# 2. EXPLICIT JSON SCHEMA
# =====================================================

schema = StructType([
    StructField("device_id", StringType(), True),
    StructField("event_time", StringType(), True),
    StructField("temperature", StringType(), True),
    StructField("country", StringType(), True),
    StructField("_corrupt_record", StringType(), True)
])

# =====================================================
# 3. READ ORIGINAL JSON EVENTS FROM KAFKA
# =====================================================

kafka_df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "advanced_events")
    .option("startingOffsets", "earliest")
    .option("failOnDataLoss", "false")
    .load()
)

# =====================================================
# 4. PARSE JSON AND PRESERVE ORIGINAL PAYLOAD
# =====================================================

raw = kafka_df.select(
    col("key").cast("string").alias("source_line"),
    col("value").cast("string").alias("raw_payload")
)

parsed = raw.withColumn(
    "data",
    from_json(
        col("raw_payload"),
        schema,
        {"mode": "PERMISSIVE",
         "columnNameOfCorruptRecord": "_corrupt_record"}
    )
)

checked = parsed.select(
    "source_line",
    "raw_payload",
    col("data.device_id").alias("device_id"),
    col("data.event_time").alias("event_time"),
    col("data.temperature").alias("temperature"),
    col("data.country").alias("country"),
    col("data._corrupt_record").alias("_corrupt_record"),
    col("data").isNull().alias("json_is_null")
)

# =====================================================
# 5. VALIDATE EVENTS
# =====================================================

checked = (
    checked
    .withColumn(
        "temperature_num",
        col("temperature").cast("double")
    )
    .withColumn(
        "event_timestamp",
        to_timestamp(col("event_time"))
    )
    .withColumn(
        "country_normalized",
        lower(trim(col("country")))
    )
)

valid_countries = [
    "fr", "france",
    "usa", "us", "united states",
    "germany", "de",
    "spain", "es"
]

checked = checked.withColumn(
    "rejection_reason",
    concat_ws(
        "; ",

        when(
            col("_corrupt_record").isNotNull() |
            col("json_is_null"),
            lit("Malformed JSON")
        ),

        when(
            col("device_id").isNull() |
            (trim(col("device_id")) == ""),
            lit("Missing device ID")
        ),

        when(
            col("device_id").isNotNull() &
            (~col("device_id").rlike("^sensor-[0-9]+$")),
            lit("Invalid device ID")
        ),

        when(
            col("event_time").isNull() |
            (trim(col("event_time")) == ""),
            lit("Missing event timestamp")
        ),

        when(
            col("event_time").isNotNull() &
            col("event_timestamp").isNull(),
            lit("Invalid event timestamp")
        ),

        when(
            col("temperature").isNull() |
            (trim(col("temperature")) == ""),
            lit("Missing temperature")
        ),

        when(
            col("temperature").isNotNull() &
            (trim(col("temperature")) != "") &
            col("temperature_num").isNull(),
            lit("Temperature is not numeric")
        ),

        when(
            col("temperature_num") == -999,
            lit("Invalid temperature sentinel value")
        ),

        when(
            col("temperature_num").isNotNull() &
            (col("temperature_num") != -999) &
            (
                (col("temperature_num") < -50) |
                (col("temperature_num") > 60)
            ),
            lit("Temperature outside accepted range [-50, 60]")
        ),

        when(
            col("country").isNull() |
            (trim(col("country")) == ""),
            lit("Missing country")
        ),

        when(
            col("country").isNotNull() &
            (trim(col("country")) != "") &
            (~col("country_normalized").isin(valid_countries)),
            lit("Invalid country value")
        )
    )
)

# =====================================================
# 6. SPLIT VALID AND INVALID EVENTS
# =====================================================

valid = checked.filter(
    col("rejection_reason") == ""
).select(
    "device_id",
    col("event_timestamp").alias("event_time"),
    "temperature_num",
    "country",
    "raw_payload"
)

invalid = checked.filter(
    col("rejection_reason") != ""
).select(
    "source_line",
    "raw_payload",
    "device_id",
    "event_time",
    "temperature",
    "country",
    "rejection_reason"
)

# =====================================================
# 7. INVALID EVENTS OUTPUT
# =====================================================

invalid_query = (
    invalid.writeStream
    .queryName("invalid_events")
    .format("console")
    .outputMode("append")
    .option("truncate", "false")
    .option("numRows", "20")
    .option(
        "checkpointLocation",
        "advanced_spark_lab/checkpoints/invalid"
    )
    .trigger(processingTime="5 seconds")
    .start()
)

# =====================================================
# 8. SHARED WATERMARKED VALID STREAM
# =====================================================

watermarked = valid.withWatermark("event_time", "10 minutes")

# =====================================================
# 9. TUMBLING WINDOW: 5 MINUTES
# =====================================================

tumbling = (
    watermarked
    .groupBy(
        window(col("event_time"), "5 minutes"),
        col("device_id")
    )
    .count()
    .filter(col("device_id") != "sensor-9999")
    .select(
        lit("TUMBLING").alias("window_type"),
        col("window.start").alias("window_start"),
        col("window.end").alias("window_end"),
        "device_id",
        "count"
    )
)

tumbling_query = (
    tumbling.writeStream
    .queryName("tumbling_windows")
    .format("console")
    .outputMode("append")
    .option("truncate", "false")
    .option("numRows", "30")
    .option(
        "checkpointLocation",
        "advanced_spark_lab/checkpoints/tumbling"
    )
    .trigger(processingTime="5 seconds")
    .start()
)

# =====================================================
# 10. SLIDING WINDOW: 5 MINUTES / 1 MINUTE
# =====================================================

sliding = (
    watermarked
    .groupBy(
        window(
            col("event_time"),
            "5 minutes",
            "1 minute"
        ),
        col("device_id")
    )
    .count()
    .filter(col("device_id") != "sensor-9999")
    .select(
        lit("SLIDING").alias("window_type"),
        col("window.start").alias("window_start"),
        col("window.end").alias("window_end"),
        "device_id",
        "count"
    )
)

sliding_query = (
    sliding.writeStream
    .queryName("sliding_windows")
    .format("console")
    .outputMode("append")
    .option("truncate", "false")
    .option("numRows", "30")
    .option(
        "checkpointLocation",
        "advanced_spark_lab/checkpoints/sliding"
    )
    .trigger(processingTime="5 seconds")
    .start()
)

# =====================================================
# 11. SESSION WINDOW: 2-MINUTE GAP
# =====================================================

sessions = (
    watermarked
    .groupBy(
        session_window(
            col("event_time"),
            "2 minutes"
        ),
        col("device_id")
    )
    .count()
    .filter(col("device_id") != "sensor-9999")
    .select(
        lit("SESSION").alias("window_type"),
        col("session_window.start").alias("window_start"),
        col("session_window.end").alias("window_end"),
        "device_id",
        "count"
    )
)

session_query = (
    sessions.writeStream
    .queryName("session_windows")
    .format("console")
    .outputMode("append")
    .option("truncate", "false")
    .option("numRows", "30")
    .option(
        "checkpointLocation",
        "advanced_spark_lab/checkpoints/session"
    )
    .trigger(processingTime="5 seconds")
    .start()
)

# =====================================================
# 12. KEEP ALL QUERIES RUNNING
# =====================================================

print("Invalid-event query running.")
print("Tumbling-window query running.")
print("Sliding-window query running.")
print("Session-window query running.")
print("Waiting for Kafka events...")

spark.streams.awaitAnyTermination()
