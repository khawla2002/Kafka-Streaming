import json
from kafka import KafkaConsumer

consumer = KafkaConsumer(
    "transactions_dirty_json",
    "transactions_dirty_json_errors",
    bootstrap_servers="localhost:9092",
    auto_offset_reset="earliest",
    enable_auto_commit=True,
    group_id="dirty_json_group"
)

print("Listening for dirty JSON events...")

for message in consumer:
    try:
        record = json.loads(message.value.decode("utf-8"))

        if message.topic == "transactions_dirty_json_errors":
            print("REJECTED EVENT:", record)
        else:
            print("VALID EVENT:", record)

    except (json.JSONDecodeError, UnicodeDecodeError) as error:
        print("Malformed JSON:", error)
