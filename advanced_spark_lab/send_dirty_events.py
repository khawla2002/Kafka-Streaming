import json
import time
from kafka import KafkaProducer

INPUT_FILE = "advanced_spark_lab/data/events_dirty.json"
TOPIC = "advanced_events"

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    key_serializer=lambda k: k.encode("utf-8"),
    value_serializer=lambda v: v.encode("utf-8")
)

print("Sending original dirty JSON events...")

sent = 0

with open(INPUT_FILE, "r", encoding="utf-8") as file:
    for line_number, line in enumerate(file, start=1):
        raw_line = line.rstrip("\r\n")

        if not raw_line.strip():
            continue

        producer.send(
            TOPIC,
            key=str(line_number),
            value=raw_line
        )

        sent += 1

        if sent % 100 == 0:
            print(f"Sent {sent} original events")

        time.sleep(0.02)

producer.flush()
print(f"Finished sending {sent} original JSON records.")

# A valid control event advances event-time progress.
# Its aggregation row is excluded from the reported results.
watermark_event = {
    "device_id": "sensor-9999",
    "event_time": "2025-12-17T14:00:00.000000",
    "temperature": 20.0,
    "country": "FR"
}

time.sleep(5)

producer.send(
    TOPIC,
    key="watermark-control",
    value=json.dumps(watermark_event)
)
producer.flush()

print("Watermark advancement event sent.")

# Allow Spark to process the watermark event before sending an old event.
time.sleep(10)

late_event = {
    "device_id": "sensor-1",
    "event_time": "2025-12-17T10:00:00.000000",
    "temperature": 22.0,
    "country": "FR"
}

producer.send(
    TOPIC,
    key="late-test-event",
    value=json.dumps(late_event)
)
producer.flush()

print("Deliberately late event sent.")

producer.close()
print("Producer completed successfully.")
