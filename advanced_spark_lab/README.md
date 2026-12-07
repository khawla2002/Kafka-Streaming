
# Advanced Spark Structured Streaming
## Time, State, and Data Quality

### 1. Lab Overview

This lab explores advanced Spark Structured Streaming concepts using Kafka and a dirty transaction dataset.

The application validates incoming JSON events, separates valid and invalid records, and performs event-time aggregations.

### 2. Dataset

Input:
`csv_lab/data/transactions_dirty.csv`

The original dataset was not modified.

The fields used were:
- transaction_id
- user_id
- amount
- timestamp

The grouping key is user_id and the event-time field is timestamp.

### 3. Data Quality and Validation

The application checks:
- Missing transaction IDs
- Invalid transaction IDs
- Missing user IDs
- Invalid user IDs
- Missing amounts
- Non-numeric amounts
- Non-positive amounts
- Missing timestamps
- Invalid timestamp formats

Invalid records are separated from valid records and displayed with their original payload and rejection reason.

Example rejected records:

| Transaction | Problem |
|---|---|
| 3 | Missing amount |
| 4 | Invalid user ID |
| 6 | Invalid timestamp |
| 9 | Non-numeric amount |
| 11 | Missing timestamp |
| 12 | Incorrect timestamp format |

Duplicate records are preserved and counted separately because no deduplication rule was implemented.

### 4. Event Time and Watermark

The event-time field is parsed using:

`yyyy-MM-dd HH:mm:ss`

The watermark delay is 10 minutes.

A synthetic event at 12:00 was sent to advance event-time progress. A second synthetic event at 10:01 was sent afterward to test late-event handling.

The expected watermark after processing the 12:00 event is approximately 11:50.

### 5. Tumbling Windows

Configuration:
- Window duration: 5 minutes
- Slide interval: 5 minutes
- Grouping key: user_id
- Aggregation: count

Each event belongs to one fixed, non-overlapping window.

Use case: Counting transactions per user every five minutes.

### 6. Sliding Windows

Configuration:
- Window duration: 5 minutes
- Slide interval: 1 minute
- Grouping key: user_id
- Aggregation: count

An event can belong to multiple overlapping windows.

Use case: Monitoring transaction activity over the last five minutes, updated every minute.

### 7. Session Windows

Configuration:
- Inactivity gap: 2 minutes
- Grouping key: user_id
- Aggregation: count

Events belonging to the same user are grouped into sessions according to inactivity gaps.

Use case: Detecting user activity sessions in an application.

### 8. Output Modes

Append mode was used for all three window aggregations.

Results are emitted when the watermark allows the relevant windows or sessions to be finalized.

Update and complete modes can also be tested separately where supported.

### 9. Results

The actual console output is saved in:

`results/run_output.txt`

See the output log for:
- Rejected events and rejection reasons
- Tumbling window results
- Sliding window results
- Session window results

### 10. Checkpoints

Each query uses a separate checkpoint directory:

- checkpoints/invalid
- checkpoints/tumbling
- checkpoints/sliding
- checkpoints/session

This allows Spark to maintain independent progress and aggregation state.

### 11. Conclusion

This lab demonstrates how Spark Structured Streaming handles dirty streaming data, validates events, separates invalid records, processes event time, manages late data through watermarks, and performs tumbling, sliding, and session window aggregations.

## 7. Experimental Results

The following outputs were obtained by running the Advanced Spark Structured Streaming experiment using the dirty transactions dataset.

### 7.1 Tumbling Window Aggregation

A 5-minute tumbling window was used to count transactions per user.

**Sample output:**

| Window | User ID | Count |
|---|---:|---:|
| 10:00–10:05 | 105 | 1 |
| 10:05–10:10 | 104 | 1 |
| 10:00–10:05 | 101 | 1 |
| 10:05–10:10 | 101 | 1 |
| 10:00–10:05 | 102 | 2 |
| 10:00–10:05 | 104 | 1 |

### 7.2 Sliding Window Aggregation

A 5-minute sliding window with a 1-minute slide interval was used to count transactions per user.

**Sample output:**

| Window | User ID | Count |
|---|---:|---:|
| 09:56–10:01 | 101 | 1 |
| 09:58–10:03 | 101 | 1 |
| 10:00–10:05 | 105 | 1 |
| 09:58–10:03 | 102 | 2 |
| 10:02–10:07 | 104 | 2 |
| 10:05–10:10 | 104 | 1 |

### 7.3 Session Window Aggregation

A session window with a 2-minute inactivity gap was used to group transactions by user activity.

**Sample output:**

| Session Window | User ID | Count |
|---|---:|---:|
| 10:00:05–10:02:05 | 101 | 1 |
| 10:05:00–10:07:00 | 101 | 1 |
| 10:02:45–10:04:45 | 104 | 1 |
| 10:06:15–10:08:15 | 104 | 1 |
| 10:00:20–10:02:20 | 102 | 2 |
| 10:04:10–10:06:10 | 105 | 1 |

### 7.4 Invalid Record Detection

The streaming pipeline also identified invalid transactions and assigned rejection reasons.

**Example rejected record:**

| Field | Value |
|---|---|
| Transaction ID | 4 |
| User ID | abc |
| Amount | 89.9 |
| Event Timestamp | 2024-01-01 10:02:00 |
| Rejection Reason | Invalid user ID |

Other detected problems included missing amounts, non-numeric amounts, missing timestamps, and invalid timestamp formats.

### 7.5 Observations

- Tumbling windows group transactions into fixed, non-overlapping 5-minute intervals.
- Sliding windows produce overlapping 5-minute intervals, updated every minute.
- Session windows group transactions based on user activity and a 2-minute inactivity gap.
- Invalid records are separated from valid transactions and accompanied by rejection reasons.
- The experiment demonstrates how Spark Structured Streaming can process, validate, and aggregate transaction events received through Kafka.

