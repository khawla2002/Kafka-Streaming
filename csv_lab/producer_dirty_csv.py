import csv
import time
from datetime import datetime
from kafka import KafkaProducer

TOPIC = "transactions_dirty_csv"

producer = KafkaProducer(
    bootstrap_servers="localhost:9092"
)

with open("csv_lab/data/transactions_dirty.csv", newline="") as file:
    reader = csv.DictReader(file)

    for row in reader:
        message = ",".join(row.get(k, "") or "" for k in [
            "transaction_id", "user_id", "amount", "timestamp"
        ])

        producer.send(TOPIC, value=message.encode("utf-8"))
        print("Sent:", message)
        time.sleep(0.2)

producer.flush()
producer.close()
print("Dirty CSV streaming completed.")
