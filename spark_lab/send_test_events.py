
from kafka import KafkaProducer
import json
import time

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    key_serializer=lambda k: k.encode("utf-8")
)

events = [
    {"transaction_id": "T001", "city": "Paris", "amount": 120.5},
    {"transaction_id": "T002", "city": "Lyon", "amount": 25.0},
    {"transaction_id": "T003", "city": "Paris", "amount": 85.0},
    {"transaction_id": "T004", "city": "Marseille", "amount": 40.0},
    {"transaction_id": "T005", "city": "Lille", "amount": 200.0},
]

for event in events:
    producer.send(
        "transactions",
        key=event["transaction_id"],
        value=event
    )
    print("Sent:", event)
    time.sleep(2)

producer.flush()
producer.close()

print("All events sent successfully!")

