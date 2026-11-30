import csv
import json
from datetime import datetime
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda value: json.dumps(value).encode("utf-8")
)

def validate(record):
    if not record.get("transaction_id", "").isdigit():
        raise ValueError("Invalid transaction ID")

    if not record.get("user_id", "").isdigit():
        raise ValueError("Invalid user ID")

    if not record.get("amount", ""):
        raise ValueError("Missing amount")

    float(record["amount"])

    datetime.strptime(
        record.get("timestamp", ""),
        "%Y-%m-%d %H:%M:%S"
    )

with open("csv_lab/data/transactions_dirty.csv", newline="") as file:
    reader = csv.DictReader(file)

    for row in reader:
        record = {
            "transaction_id": row.get("transaction_id", ""),
            "user_id": row.get("user_id", ""),
            "amount": row.get("amount", ""),
            "timestamp": row.get("timestamp", "")
        }

        try:
            validate(record)

            record["transaction_id"] = int(record["transaction_id"])
            record["user_id"] = int(record["user_id"])
            record["amount"] = float(record["amount"])

            producer.send("transactions_dirty_json", value=record)
            print("VALID:", record)

        except (ValueError, TypeError) as error:
            producer.send("transactions_dirty_json_errors", value={
                "record": record,
                "error": str(error)
            })
            print("REJECTED:", record, "|", error)

producer.flush()
producer.close()

print("Dirty JSON streaming completed.")
