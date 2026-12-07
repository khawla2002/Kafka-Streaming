from datetime import datetime
from pyspark.sql import SparkSession
from pyspark.sql.functions import window

spark = (SparkSession.builder
    .appName("SlidingWindowOverlapVerification")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "2")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate())

spark.sparkContext.setLogLevel("ERROR")

events = [
    ("sensor-42", datetime.fromisoformat("2025-12-17T13:17:07.063211"))
]

df = spark.createDataFrame(events, ["device_id", "event_time"])

result = (
    df.groupBy(
        window("event_time", "5 minutes", "1 minute").alias("window"),
        "device_id"
    )
    .count()
    .select("window.start", "window.end", "device_id", "count")
    .orderBy("start")
)

rows = result.collect()

print("SLIDING WINDOW TEST")
for row in rows:
    print(f"[{row['start']}, {row['end']}) | {row['device_id']} | count={row['count']}")

print(f"TOTAL WINDOWS: {len(rows)}")
assert len(rows) == 5, f"Expected 5 windows, got {len(rows)}"
print("PASS: one event contributes to exactly five overlapping windows.")

spark.stop()
