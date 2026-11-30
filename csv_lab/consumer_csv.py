# Write your
from kafka import KafkaConsumer

consumer = KafkaConsumer(
    "transactions",
    bootstrap_servers="localhost:9092",
    group_id="csv-consumer-group-2",
    auto_offset_reset="earliest",
    enable_auto_commit=False
)

print("Waiting for messages...")

try:
    for message in consumer:

        value = message.value.decode("utf-8")

        print(
            f"Partition: {message.partition} | "
            f"Offset: {message.offset} | "
            f"Message: {value}"
        )

        consumer.commit()

except KeyboardInterrupt:
    print("Consumer stopped.")

finally:
    consumer.close()
