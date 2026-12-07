
# Introduction to Spark Streaming

## Lab Overview

This lab introduces Apache Spark Structured Streaming and demonstrates how to build a Kafka-to-Spark streaming pipeline.

## Implementation

The project includes:

- `spark_streaming.py`: Connects Spark to Kafka, reads streaming messages, converts binary values into strings and displays them.
- `spark_filter.py`: Parses JSON events, filters transactions with an amount greater than 50 and displays the results.
- `send_test_events.py`: Sends sample transaction events to the Kafka topic.

## Reflection Questions

### 1. How is Spark Streaming different from a Kafka consumer?

A Kafka consumer reads messages from Kafka. Spark Structured Streaming reads data from Kafka but also allows us to perform transformations, filtering and processing on streaming data.

### 2. What role does Kafka play in this pipeline?

Kafka acts as the message broker. It receives, stores and distributes incoming events to consumers such as Spark.

### 3. What role does Spark play?

Spark processes the incoming data. It reads messages from Kafka, transforms them, filters them and produces the desired output.

### 4. Why separate data storage (Kafka) from computation (Spark)?

Separating storage and computation allows each system to operate independently. Kafka manages incoming data and Spark handles processing. This makes the architecture more flexible, scalable and easier to maintain.

