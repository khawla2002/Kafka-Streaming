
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
    trim
)
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType
)

# =====================================================
# 1. CREATE SPARK SESSION
# =====================================================

spark = SparkSession.builder \
    .appName("AdvancedSparkStructuredStreaming") \
    .master("local[*]") \
    .config(
        "spark.jars.packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.6"
    ) \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

print("Advanced Spark Streaming application started!")

# =====================================================
# 2. DEFINE JSON SCHEMA
# =====================================================

schema = StructType([
    StructField("transaction_id", StringType(), True),
    StructField("user_id", StringType(), True),
    StructField("amount", StringType(), True),
    StructField("event_timestamp", StringType(), True),
    StructField("raw_payload", StringType(), True),
    StructField("source_row", StringType(), True)
])

# =====================================================
# 3. READ FROM KAFKA
# =====================================================

kafka_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "advanced_transactions") \
    .option("startingOffsets", "latest") \
    .option("failOnDataLoss", "false") \
    .load()

# =====================================================
# 4. PARSE JSON
# =====================================================

parsed = kafka_df.select(
    from_json(
        col("value").cast("string"),
        schema
    ).alias("data")
).select("data.*")

# =====================================================
# 5. VALIDATE DATA
# =====================================================

checked = parsed \
    .withColumn(
        "amount_num",
        col("amount").cast("double")
    ) \
    .withColumn(
        "event_time",
        to_timestamp(
            col("event_timestamp"),
            "yyyy-MM-dd HH:mm:ss"
        )
    )

checked = checked.withColumn(
    "rejection_reason",
    concat_ws(
        "; ",
        when(
            col("transaction_id").isNull() |
            (trim(col("transaction_id")) == ""),
            lit("Missing transaction ID")
        ),
        when(
            ~col("transaction_id").rlike("^[0-9]+$"),
            lit("Invalid transaction ID")
        ),
        when(
            col("user_id").isNull() |
            (trim(col("user_id")) == ""),
            lit("Missing user ID")
        ),
        when(
            ~col("user_id").rlike("^[0-9]+$"),
            lit("Invalid user ID")
        ),
        when(
            col("amount").isNull() |
            (trim(col("amount")) == ""),
            lit("Missing amount")
        ),
        when(
            col("amount_num").isNull(),
            lit("Amount is not numeric")
        ),
        when(
            col("amount_num") <= 0,
            lit("Amount must be positive")
        ),
        when(
            col("event_timestamp").isNull() |
            (trim(col("event_timestamp")) == ""),
            lit("Missing event timestamp")
        ),
        when(
            col("event_time").isNull(),
            lit("Invalid event timestamp")
        )
    )
)

# =====================================================
# 6. SPLIT VALID AND INVALID EVENTS
# =====================================================

valid = checked.filter(
    col("rejection_reason") == ""
).select(
    "transaction_id",
    "user_id",
    "amount_num",
    "event_time",
    "raw_payload"
)

invalid = checked.filter(
    col("rejection_reason") != ""
).select(
    "transaction_id",
    "user_id",
    "amount",
    "event_timestamp",
    "raw_payload",
    "rejection_reason"
)

# =====================================================
# 7. INVALID EVENTS OUTPUT
# =====================================================

invalid_query = invalid.writeStream \
    .format("console") \
    .outputMode("append") \
    .option("truncate", "false") \
    .option(
        "checkpointLocation",
        "advanced_spark_lab/checkpoints/invalid"
    ) \
    .trigger(processingTime="5 seconds") \
    .start()

# =====================================================
# 8. TUMBLING WINDOW
# =====================================================

tumbling = valid \
    .withWatermark("event_time", "10 minutes") \
    .groupBy(
        window(col("event_time"), "5 minutes"),
        col("user_id")
    ) \
    .count()

tumbling_query = tumbling.writeStream \
    .format("console") \
    .outputMode("append") \
    .option("truncate", "false") \
    .option(
        "checkpointLocation",
        "advanced_spark_lab/checkpoints/tumbling"
    ) \
    .trigger(processingTime="5 seconds") \
    .start()

# =====================================================
# 9. SLIDING WINDOW
# =====================================================

sliding = valid \
    .withWatermark("event_time", "10 minutes") \
    .groupBy(
        window(
            col("event_time"),
            "5 minutes",
            "1 minute"
        ),
        col("user_id")
    ) \
    .count()

sliding_query = sliding.writeStream \
    .format("console") \
    .outputMode("append") \
    .option("truncate", "false") \
    .option(
        "checkpointLocation",
        "advanced_spark_lab/checkpoints/sliding"
    ) \
    .trigger(processingTime="5 seconds") \
    .start()

# =====================================================
# 10. SESSION WINDOW
# =====================================================

sessions = valid \
    .withWatermark("event_time", "10 minutes") \
    .groupBy(
        session_window(
            col("event_time"),
            "2 minutes"
        ),
        col("user_id")
    ) \
    .count()

session_query = sessions.writeStream \
    .format("console") \
    .outputMode("append") \
    .option("truncate", "false") \
    .option(
        "checkpointLocation",
        "advanced_spark_lab/checkpoints/session"
    ) \
    .trigger(processingTime="5 seconds") \
    .start()

# =====================================================
# 11. KEEP ALL QUERIES RUNNING
# =====================================================

print("Validation query running.")
print("Tumbling window query running.")
print("Sliding window query running.")
print("Session window query running.")
print("Waiting for Kafka events...")

spark.streams.awaitAnyTermination()

