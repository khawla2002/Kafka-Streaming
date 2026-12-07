import json
import time
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda value: json.dumps(value).encode("utf-8")
)

control = {
    "device_id": "sensor-control",
    "event_time": "2025-12-17T14:00:00"
}

late = {
    "device_id": "sensor-late",
    "event_time": "2025-12-17T10:00:00"
}

producer.send("late_test_events", value=control).get()
producer.flush()
print("Sent control event: 14:00. Waiting 20 seconds...")
time.sleep(20)

producer.send("late_test_events", value=late).get()
producer.flush()
print("Sent late event: 10:00.")
producer.close()
