
import csv
import json
import time
from kafka import KafkaProducer

INPUT_FILE = "csv_lab/data/transactions_dirty.csv"
TOPIC = "advanced_transactions"

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    key_serializer=lambda k: k.encode("utf-8"),
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

print("Reading original dirty CSV dataset...")

with open(INPUT_FILE, "r", encoding="utf-8", newline="") as file:
    reader = csv.reader(file)
    header = next(reader)

    for row_number, row in enumerate(reader, start=2):

        # Preserve every original row, including incomplete rows.
        event = {
            "transaction_id": row[0] if len(row) > 0 else None,
            "user_id": row[1] if len(row) > 1 else None,
            "amount": row[2] if len(row) > 2 else None,
            "event_timestamp": row[3] if len(row) > 3 else None,
            "raw_payload": ",".join(row),
            "source_row": row_number
        }

        producer.send(
            TOPIC,
            key=str(row_number),
            value=event
        )

        print("Sent:", event)
        time.sleep(0.3)

producer.flush()
print("Original dataset sent successfully!")

# Send a valid event to advance event-time progress.
time.sleep(8)

watermark_event = {
    "transaction_id": "9001",
    "user_id": "999",
    "amount": "10.0",
    "event_timestamp": "2024-01-01 12:00:00",
    "raw_payload": "9001,999,10.0,2024-01-01 12:00:00",
    "source_row": "synthetic_watermark"
}

producer.send(
    TOPIC,
    key="watermark",
    value=watermark_event
)

producer.flush()
print("Watermark advancement event sent.")

# Allow Spark to process the advancement event first.
time.sleep(8)

# Send a deliberately late event.
late_event = {
    "transaction_id": "9002",
    "user_id": "101",
    "amount": "50.0",
    "event_timestamp": "2024-01-01 10:01:00",
    "raw_payload": "9002,101,50.0,2024-01-01 10:01:00",
    "source_row": "synthetic_late"
}

producer.send(
    TOPIC,
    key="late",
    value=late_event
)

producer.flush()
producer.close()

print("Late event sent.")
print("Producer completed successfully!")

