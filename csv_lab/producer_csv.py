
import csv
import time
from pathlib import Path
from kafka import KafkaProducer

# Connect to Kafka
producer = KafkaProducer(
    bootstrap_servers="localhost:9092"
)

# Define Kafka topic
topic = "transactions"

# Locate CSV file
base_dir = Path(__file__).resolve().parent
csv_file = base_dir / "data" / "transactions.csv"

# Read CSV file
with open(csv_file, "r", newline="", encoding="utf-8") as file:

    reader = csv.reader(file)

    # Skip header
    header = next(reader)

    print("Header:", header)

    # Send each row separately
    for row in reader:

        message = ",".join(row)

        producer.send(
            topic,
            value=message.encode("utf-8")
        )

        print("Sent:", message)

        # Wait 1 second between messages
        time.sleep(1)

# Ensure all messages are delivered
producer.flush()

# Close connection
producer.close()

print("Streaming completed!")
