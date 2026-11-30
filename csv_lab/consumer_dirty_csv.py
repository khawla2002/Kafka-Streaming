from datetime import datetime
from kafka import KafkaConsumer

consumer = KafkaConsumer(
    "transactions_dirty_csv",
    bootstrap_servers="localhost:9092",
    auto_offset_reset="earliest",
    enable_auto_commit=True,
    group_id="dirty_csv_group"
)

print("Listening for dirty CSV records...")

for message in consumer:
    try:
        row = message.value.decode("utf-8").split(",")

        if len(row) != 4:
            raise ValueError("Incorrect number of columns")

        transaction_id, user_id, amount, timestamp = row

        if not transaction_id.isdigit():
            raise ValueError("Invalid transaction ID")

        if not user_id.isdigit():
            raise ValueError("Invalid user ID")

        float(amount)

        datetime.strptime(timestamp, "%Y-%m-%d %H:%M:%S")

        print("VALID:", row)

    except (ValueError, UnicodeDecodeError) as error:
        print("REJECTED:", message.value, "| Reason:", error)
