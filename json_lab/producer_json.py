import csv
import json
from kafka import KafkaProducer

TOPIC = "transactions_json"
CSV_FILE = "csv_lab/data/transactions.csv"

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda value: json.dumps(value).encode("utf-8")
)

with open(CSV_FILE, "r", newline="") as file:
    reader = csv.DictReader(file)

    for row in reader:
        try:
            record = {
                "transaction_id": int(row["transaction_id"]),
                "user_id": int(row["user_id"]),
                "amount": float(row["amount"]),
                "timestamp": row["timestamp"]
            }

            producer.send(TOPIC, value=record)
            print("Sent:", record)

        except (ValueError, KeyError) as error:
            print("Invalid row:", row, error)

producer.flush()
producer.close()

print("JSON production completed.")
