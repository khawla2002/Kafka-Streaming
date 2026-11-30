# Kafka Streaming with CSV

## Dataset
transactions.csv contains clean transaction records.
transactions_dirty.csv contains incomplete, invalid, and duplicate records.

## Scripts
- producer_csv.py: clean CSV producer.
- consumer_csv.py: clean CSV consumer.
- producer_dirty_csv.py: dirty CSV producer.
- consumer_dirty_csv.py: dirty CSV consumer.

## Topics
- Use the topic configured in producer_csv.py for clean events.
- transactions_dirty_csv: dirty CSV events.

## Data Quality
Dirty records may contain missing amounts, invalid IDs, malformed timestamps, incomplete rows, and duplicates.

## Offsets and Consumer Groups
Consumers use Kafka offsets and consumer groups to track progress and replay retained messages.

## Observations
CSV messages are transmitted as bytes. Kafka does not interpret their columns or data types. Ordering is guaranteed within a partition, not across multiple partitions.
