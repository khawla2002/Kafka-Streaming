
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType
)

# 1. Create Spark session
spark = SparkSession.builder \
    .appName("SparkStreamingFilterLab") \
    .master("local[*]") \
    .config(
        "spark.jars.packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.6"
    ) \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# 2. Define the JSON structure
schema = StructType([
    StructField("transaction_id", StringType(), True),
    StructField("city", StringType(), True),
    StructField("amount", DoubleType(), True)
])

# 3. Read the Kafka stream
df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "transactions") \
    .option("startingOffsets", "latest") \
    .load()

# 4. Convert binary values to strings
messages = df.select(
    col("value").cast("string").alias("json_value")
)

# 5. Parse JSON into columns
parsed = messages.select(
    from_json(col("json_value"), schema).alias("data")
).select("data.*")

# 6. Filter transactions above 50
filtered = parsed.filter(col("amount") > 50)

# 7. Select the columns we want
result = filtered.select(
    "transaction_id",
    "city",
    "amount"
)

# 8. Write results to the console
query = result.writeStream \
    .format("console") \
    .outputMode("append") \
    .option("truncate", "false") \
    .option("checkpointLocation", "spark_lab/checkpoint_filter") \
    .trigger(processingTime="5 seconds") \
    .start()

print("Spark Streaming filter application started!")

query.awaitTermination()

