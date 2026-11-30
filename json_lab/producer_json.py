import csv
import json
import argparse
from kafka import KafkaProducer

parser = argparse.ArgumentParser()
parser.add_argument("--source", choices=["json", "csv"], default="json")
args = parser.parse_args()

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda value: json.dumps(value).encode("utf-8")
)

def send_record(record):
    producer.send("events_json_raw", value=record)

    # Route flight records with count >= 100 to the filtered topic.
    if "count" in record and record["count"] >= 100:
        producer.send("events_json_filtered", value=record)

    print("Sent:", record)

if args.source == "json":
    filename = "json_lab/2015-summary.json"

    with open(filename, "r") as file:
        for line_number, line in enumerate(file, 1):
            try:
                record = json.loads(line)

                if not isinstance(record, dict):
                    raise ValueError("Expected a JSON object")

                send_record(record)

            except (json.JSONDecodeError, ValueError) as error:
                print(f"Rejected line {line_number}: {error}")

else:
    filename = "csv_lab/data/transactions.csv"

    with open(filename, "r", newline="") as file:
        reader = csv.DictReader(file)

        for row in reader:
            try:
                record = {
                    "transaction_id": int(row["transaction_id"]),
                    "user_id": int(row["user_id"]),
                    "amount": float(row["amount"]),
                    "timestamp": row["timestamp"],
                    "currency": "EUR"
                }

                send_record(record)

            except (ValueError, KeyError) as error:
                print("Rejected CSV row:", row, error)

producer.flush()
producer.close()

print("JSON streaming completed.")
