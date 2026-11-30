import json
import os
from kafka import KafkaConsumer

TOPIC = os.getenv("KAFKA_TOPIC", "events_json_raw")
GROUP = os.getenv("KAFKA_GROUP", "json_consumer_group")

consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers="localhost:9092",
    auto_offset_reset="earliest",
    enable_auto_commit=True,
    group_id=GROUP
)

print("Listening to:", TOPIC)

for message in consumer:
    try:
        record = json.loads(message.value.decode("utf-8"))

        if not isinstance(record, dict):
            raise ValueError("Expected a JSON object")

        print("\nReceived:", record)
        print("Origin:", record.get("ORIGIN_COUNTRY_NAME", "N/A"))
        print("Destination:", record.get("DEST_COUNTRY_NAME", "N/A"))
        print("Count:", record.get("count", "N/A"))
        print("Currency:", record.get("currency", "Unknown"))

    except (json.JSONDecodeError, UnicodeDecodeError, ValueError) as error:
        print("Malformed event:", error)
