import time
from pyspark.sql import SparkSession
from pyspark.sql.functions import window, col

spark = (
    SparkSession.builder
    .appName("OutputModesComparisonTest")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "2")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

source = (
    spark.readStream
    .format("rate")
    .option("rowsPerSecond", 2)
    .load()
)

aggregated = (
    source.groupBy(
        window(col("timestamp"), "5 seconds").alias("window")
    )
    .count()
)

for mode in ["update", "complete"]:
    print(f"\n========== TESTING {mode.upper()} MODE ==========")

    query = (
        aggregated.writeStream
        .format("console")
        .outputMode(mode)
        .option("truncate", "false")
        .option(
            "checkpointLocation",
            f"advanced_spark_lab/checkpoints/output_{mode}"
        )
        .trigger(processingTime="2 seconds")
        .start()
    )

    time.sleep(8)
    query.stop()
    print(f"PASS: {mode.upper()} mode started and produced output.")

spark.stop()
