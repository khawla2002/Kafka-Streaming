import json
from kafka import KafkaConsumer

TOPIC = "transactions_json"

consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers="localhost:9092",
    auto_offset_reset="earliest",
    enable_auto_commit=True,
    group_id="json_consumer_group"
)

print("Listening for JSON messages...")

for message in consumer:
    try:
        record = json.loads(message.value.decode("utf-8"))

        print("\nReceived transaction:")
        print("Transaction ID:", record.get("transaction_id"))
        print("User ID:", record.get("user_id"))
        print("Amount:", record.get("amount"))
        print("Timestamp:", record.get("timestamp"))

    except (json.JSONDecodeError, UnicodeDecodeError) as error:
        print("Invalid JSON message:", error)
