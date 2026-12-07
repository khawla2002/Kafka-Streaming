from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_timestamp, session_window

spark = (
    SparkSession.builder
    .appName("SessionGapComparisonTest")
    .master("local[*]")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

events = [
    ("sensor-42", "2025-12-17 12:00:00"),
    ("sensor-42", "2025-12-17 12:01:00"),
    ("sensor-42", "2025-12-17 12:04:00"),
]

df = spark.createDataFrame(events, ["device_id", "event_time"])
df = df.withColumn("event_time", to_timestamp("event_time"))

for gap in ["2 minutes", "4 minutes"]:
    result = (
        df.groupBy(
            session_window(col("event_time"), gap).alias("session"),
            col("device_id")
        )
        .count()
        .select(
            col("session.start").alias("start"),
            col("session.end").alias("end"),
            "device_id",
            "count"
        )
        .orderBy("start")
    )

    rows = result.collect()
    print(f"\nSESSION GAP: {gap}")
    for row in rows:
        print(f"[{row['start']}, {row['end']}) | {row['device_id']} | count={row['count']}")
    print(f"TOTAL SESSIONS: {len(rows)}")

spark.stop()
