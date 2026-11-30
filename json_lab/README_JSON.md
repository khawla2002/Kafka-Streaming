# Kafka Streaming with JSON

## Dataset
2015-summary.json contains newline-delimited flight records.

## Producers and Consumers
- producer_json.py: streams JSON records and supports CSV-to-JSON conversion.
- consumer_json.py: consumes and parses JSON messages.
- producer_dirty_json.py: converts dirty CSV records into JSON and validates them.
- consumer_dirty_json.py: consumes valid and rejected JSON events.

## Kafka Topics
- events_json_raw: all valid JSON events.
- events_json_filtered: flight events with count >= 100.
- transactions_dirty_json: valid transaction events.
- transactions_dirty_json_errors: rejected transaction events.

## Schema Evolution
The transaction producer includes a currency field. The consumer uses get() with a default value, allowing it to handle missing fields and additional fields.

## Replay and Debugging
Consumers use auto_offset_reset=earliest and configurable consumer groups. A new group can replay retained Kafka messages.

## Schema Decisions
Transaction IDs and user IDs are integers, amounts are floating-point numbers, and timestamps are strings. Flight origin and destination are strings and count is an integer.

## Reflection
JSON is self-describing and supports structured fields, unlike CSV. Schema evolution can cause compatibility problems when fields are added, removed, or change types. Kafka retains events and offsets, making replay and debugging possible.
