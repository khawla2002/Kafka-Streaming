
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

# 1. Create Spark session
spark = SparkSession.builder \
    .appName("KafkaSparkStreamingLab") \
    .master("local[*]") \
    .config(
        "spark.jars.packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.6"
    ) \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

print("Spark session created successfully!")

# 2. Read data continuously from Kafka
df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "transactions") \
    .option("startingOffsets", "latest") \
    .load()

# 3. Inspect the Kafka DataFrame schema
print("Kafka DataFrame schema:")
df.printSchema()

# 4. Convert binary Kafka values into strings
messages = df.select(
    col("key").cast("string").alias("key"),
    col("value").cast("string").alias("message")
)

# 5. Display incoming messages
query1 = messages.writeStream \
    .format("console") \
    .outputMode("append") \
    .option("truncate", "false") \
    .option("checkpointLocation", "spark_lab/checkpoint_inspect") \
    .start()

query1.awaitTermination()

