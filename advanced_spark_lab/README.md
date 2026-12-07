# Advanced Spark Structured Streaming
# Advanced Spark Structured Streaming
## Time, State, and Data Quality

## 1. Lab Overview

This lab explores advanced Apache Spark Structured Streaming concepts using Kafka and a dirty JSON sensor-event dataset.

The application:
- Reads JSON events from Kafka.
- Parses records using an explicit schema.
- Validates incoming data and identifies malformed or invalid records.
- Separates valid and invalid records while preserving rejected payloads and reasons.
- Uses event-time processing and a 10-minute watermark.
- Performs tumbling, sliding, and session window aggregations.

The implementation uses the same grouping key and count aggregation across all three window types to demonstrate how different window configurations affect streaming results.

## 2. Dataset and Kafka Input

**Input dataset:**

`advanced_spark_lab/data/events_dirty.json`

The original dataset is not modified. The producer sends its original non-empty JSON lines to Kafka without changing their contents.

**Kafka topic:** `advanced_events`

**Event fields:**

| Field | Description |
|---|---|
| `device_id` | Sensor identifier and aggregation grouping key |
| `event_time` | Original event timestamp |
| `temperature` | Temperature value |
| `country` | Country associated with the event |

The event-time column is `event_time`, and the grouping key for all aggregations is `device_id`.

## 3. Explicit Schema and Data Quality

### 3.1 Explicit schema

The application defines the following JSON schema:

| Field | Spark type | Purpose |
|---|---|---|
| `device_id` | String | Sensor grouping key |
| `event_time` | String | Original event timestamp |
| `temperature` | String | Temperature value, validated before aggregation |
| `country` | String | Country value, validated against the accepted list |
| `_corrupt_record` | String | Captures malformed JSON records |

The timestamp is converted to a Spark timestamp for event-time processing. Temperature values are validated before being used in the aggregation pipeline.

### 3.2 Validation rules

The application checks for:

- Malformed JSON.
- Missing or invalid device identifiers.
- Device IDs that do not follow the `sensor-<number>` format.
- Missing event timestamps.
- Invalid event-time values.
- Missing temperatures.
- Non-numeric temperatures.
- The invalid temperature sentinel value `-999`.
- Temperatures outside the accepted range of -50 to 60.
- Missing country values.
- Country values outside the accepted country list.

Accepted country values include `FR`, `France`, `USA`, `US`, `United States`, `Germany`, `DE`, `Spain`, and `ES`.

### 3.3 Valid and invalid records

Incoming records are separated into valid and invalid streams.

Invalid records preserve the original payload and include a rejection reason. A single record can have multiple rejection reasons.

Examples observed during execution:

| Source line | Problem |
|---|---|
| 4 | Malformed JSON |
| 7 | Invalid temperature sentinel (`-999`) |
| 10 | Temperature is not numeric (`hot`) |
| 14 | Missing temperature and invalid country |
| 19 | Invalid country value (`123`) |

One malformed input example was:

`THIS_IS_NOT_JSON`

It was identified as malformed JSON, with missing required fields also reported.

Another rejected record contained a temperature value of `-999`, which was rejected as an invalid sentinel.

The invalid-record output retains the original payload and rejection reason. Valid records continue through the aggregation queries despite invalid records being present.

Duplicate records are not removed through a deduplication operation.

## 4. Event Time and Watermark

The application uses event-time processing with a 10-minute watermark:

`withWatermark("event_time", "10 minutes")`

The watermark allows Spark to manage state for event-time aggregations. It helps determine when window results can be finalized and when old aggregation state can be removed.

### Late-event experiment

The producer used in the main application sends:
- A synthetic control event with timestamp `2025-12-17T14:00:00.000000`.
- A deliberately old event with timestamp `2025-12-17T10:00:00.000000`.

The original application output alone did not conclusively demonstrate that the deliberately old event was dropped. A `sensor-1` sliding-window result covering `[09:57, 10:02)` appeared in that run.

A separate controlled Kafka experiment was therefore performed using:
- A dedicated Kafka topic: `late_test_events`.
- A separate Spark checkpoint.
- A 10-minute watermark.
- A control event to advance the watermark.
- A deliberately late event.

The test advanced the watermark to `2025-12-17 13:50:00 UTC`. After the old event was sent, Spark reported:

`numRowsDroppedByWatermark: 1`

**Result:** The controlled experiment successfully verified that Spark dropped one late event after the watermark had advanced.

The separate test avoids treating the original application's console output as proof of late-event rejection.

## 5. Tumbling Window Aggregation

**Configuration:**

| Parameter | Value |
|---|---|
| Window duration | 5 minutes |
| Slide interval | 5 minutes |
| Grouping key | `device_id` |
| Aggregation | `count` |

Tumbling windows are fixed, non-overlapping intervals. Each event belongs to exactly one window.

**Examples from the actual application console output:**

| Window start | Window end | Device ID | Count |
|---|---|---|---:|
| 2025-12-17 12:10:00 | 2025-12-17 12:15:00 | sensor-47 | 1 |
| 2025-12-17 12:05:00 | 2025-12-17 12:10:00 | sensor-23 | 1 |
| 2025-12-17 12:00:00 | 2025-12-17 12:05:00 | sensor-36 | 1 |

### Experiment A: Window boundary

The original dataset did not contain an event exactly on a five-minute boundary. A worked timestamp example was therefore used to illustrate boundary behavior.

Consider an event at `2025-12-17 12:15:00`.

It belongs to:

`[12:15:00, 12:20:00)`

It does not belong to:

`[12:10:00, 12:15:00)`

The start of a window is inclusive and its end is exclusive. An event exactly on a boundary therefore belongs to the new window.

**Use case:** Periodic reporting, such as counting sensor events every five minutes.

## 6. Sliding Window Aggregation

**Configuration:**

| Parameter | Value |
|---|---|
| Window duration | 5 minutes |
| Slide interval | 1 minute |
| Grouping key | `device_id` |
| Aggregation | `count` |

Sliding windows overlap. Because a new window starts every minute while each window lasts five minutes, one event can contribute to multiple windows.

**Examples from the actual application console output:**

| Window start | Window end | Device ID | Count |
|---|---|---|---:|
| 2025-12-17 12:10:00 | 2025-12-17 12:15:00 | sensor-47 | 1 |
| 2025-12-17 11:37:00 | 2025-12-17 11:42:00 | sensor-27 | 1 |
| 2025-12-17 12:19:00 | 2025-12-17 12:24:00 | sensor-12 | 1 |

### Experiment B: Sliding window overlap

The original dataset contains an event for `sensor-42` at:

`2025-12-17 13:17:07.063211`

A separate controlled Spark test used this event to verify the overlapping-window behavior.

Spark assigned the event to the following five windows:

| Window | Count |
|---|---:|
| [13:13:00, 13:18:00) | 1 |
| [13:14:00, 13:19:00) | 1 |
| [13:15:00, 13:20:00) | 1 |
| [13:16:00, 13:21:00) | 1 |
| [13:17:00, 13:22:00) | 1 |

**Result:** The test passed. One event contributed to exactly five overlapping windows.

**Use case:** Continuously monitoring recent sensor activity.

## 7. Session Window Aggregation

**Configuration:**

| Parameter | Value |
|---|---|
| Inactivity gap | 2 minutes |
| Grouping key | `device_id` |
| Aggregation | `count` |

Session windows group events from the same device according to periods of activity separated by inactivity.

Unlike fixed windows, session boundaries depend on the timestamps of the events and the configured inactivity gap.

**Examples from the actual application console output:**

| Session start | Session end | Device ID | Count |
|---|---|---|---:|
| 2025-12-17 12:28:07.067657 | 2025-12-17 12:30:07.067657 | sensor-26 | 1 |
| 2025-12-17 13:16:07.068820 | 2025-12-17 13:18:07.068820 | sensor-26 | 1 |
| 2025-12-17 11:38:07.064693 | 2025-12-17 11:40:07.064693 | sensor-27 | 1 |

### Experiment C: Changing the session gap

A controlled Spark test used three events for `sensor-42`:

| Event time | Gap from previous event |
|---|---|
| 12:00 | — |
| 12:01 | 1 minute |
| 12:04 | 3 minutes |

**With a 2-minute inactivity gap**, Spark produced two sessions:

| Session | Count |
|---|---:|
| 13:00–13:03 | 2 |
| 13:04–13:06 | 1 |

**With a 4-minute inactivity gap**, Spark produced one session:

| Session | Count |
|---|---:|
| 13:00–13:08 | 3 |

**Result:** Both configurations were tested successfully. Increasing the inactivity gap merged the three events into one session, whereas the smaller gap produced two sessions.

The timestamps shown in the test output are in UTC.

**Use case:** Identifying periods of continuous device activity separated by inactivity.

## 8. Window Comparison

| Window type | Grouping behavior | Configuration | Example use case |
|---|---|---|---|
| Tumbling | Fixed, non-overlapping intervals | 5-minute window | Periodic reporting |
| Sliding | Overlapping time intervals | 5-minute window, 1-minute slide | Continuous monitoring |
| Session | Groups separated by inactivity | 2-minute gap | Detecting activity sessions |

All three application queries use:
- Event-time processing.
- `device_id` as the grouping key.
- Count aggregation.

The main difference is how each window type groups events over time.

## 9. Output Modes and Checkpointing

### 9.1 Output modes

The three window aggregation queries in the main application use **Append** output mode with the console sink.

Append mode emits finalized aggregation rows. With a watermark, results may not appear immediately after an event arrives because Spark waits until the window is considered final.

A separate Spark streaming test using the rate source was performed to verify the other output modes.

| Output mode | Behavior | Test result |
|---|---|---|
| Append | Emits finalized rows | Successfully used by the main application |
| Update | Emits rows whose values changed since the previous trigger | Successfully tested |
| Complete | Emits the entire aggregation result table at each trigger | Successfully tested |

Both Update and Complete tests produced console output across multiple batches.

These tests verified the output modes independently of the main Kafka application.

### 9.2 Checkpointing

Each streaming query uses an independent checkpoint directory:

```text
advanced_spark_lab/checkpoints/
├── invalid/
├── tumbling/
├── sliding/
└── session/
```

Separate checkpoints allow each query to maintain its own progress and state.

Additional controlled tests also use separate checkpoint directories so their state does not interfere with the main application.

Checkpoint files are generated runtime state and are excluded from Git using `.gitignore`.

## 10. Experimental Results Summary

The following experiments were completed:

| Experiment | Verification | Result |
|---|---|---|
| JSON parsing and validation | Main Kafka application | Invalid records identified and separated |
| Valid-record processing | Main Kafka application | Valid records continued through aggregation |
| Tumbling windows | Main Kafka application | 5-minute aggregation output produced |
| Sliding windows | Main application and controlled Spark test | 5 overlapping windows verified for one event |
| Session windows | Main application and controlled Spark test | 2-minute and 4-minute gaps compared successfully |
| Watermark and late events | Separate controlled Kafka test | One late event dropped after watermark advancement |
| Append output mode | Main Kafka application | Successfully used |
| Update output mode | Separate Spark test | Successfully produced output |
| Complete output mode | Separate Spark test | Successfully produced output |

The full console output from the main application is saved in:

`advanced_spark_lab/results/run_output.txt`

The console tables display sample rows and may be truncated by Spark's console output settings.

Controlled experiment scripts are stored in:

`advanced_spark_lab/tests/`

## 11. Project Structure

```text
advanced_spark_lab/
├── data/
│   └── events_dirty.json
├── results/
│   └── run_output.txt
├── tests/
│   ├── sliding_overlap_test.py
│   ├── session_gap_test.py
│   ├── late_event_test.py
│   ├── send_late_test_events.py
│   └── output_modes_test.py
├── checkpoints/
│   ├── invalid/
│   ├── tumbling/
│   ├── sliding/
│   └── session/
├── advanced_streaming.py
├── send_dirty_events.py
└── README.md
```

Checkpoint directories are generated when the streaming queries run and are not intended to be committed to the repository.

## 12. Running the Application

### Prerequisites

- Docker with the Kafka container.
- Java 17.
- Python 3.9 or later.
- Project virtual environment with the required dependencies.
- PySpark and a compatible Spark Kafka connector.

### Step 1: Activate the environment

From the project root:

```bash
source .venv/bin/activate
export JAVA_HOME=$(/usr/libexec/java_home -v 17)
```

### Step 2: Start Kafka

```bash
docker start kafka
```

If the container is already running, Docker may report that it is already started.

### Step 3: Start the Spark application

In Terminal 1:

```bash
python advanced_spark_lab/advanced_streaming.py
```

### Step 4: Send the dataset to Kafka

In Terminal 2, from the project root:

```bash
source .venv/bin/activate
python advanced_spark_lab/send_dirty_events.py
```

The producer sends the original non-empty JSON lines to the `advanced_events` topic. The Spark application reads and processes the incoming events.

### Step 5: Review the output

The recorded console output is available at:

```text
advanced_spark_lab/results/run_output.txt
```

## 13. Conclusion

This lab demonstrates how Kafka and Spark Structured Streaming can process dirty JSON sensor events while handling data-quality issues and performing event-time aggregations.

The implementation successfully:
- Reads JSON events from Kafka using an explicit schema.
- Identifies malformed records and invalid field values.
- Separates valid and invalid records while preserving rejected payloads and reasons.
- Processes valid events despite the presence of invalid input.
- Applies a 10-minute event-time watermark.
- Produces tumbling, sliding, and session window aggregations.
- Uses independent checkpoints for streaming queries.

Additional controlled experiments verified sliding-window overlap, the effect of changing session gaps, late-event rejection after watermark advancement, and the behavior of Append, Update, and Complete output modes.

Together, the main application and controlled tests demonstrate the use of time-based windows, state management, data validation, and output modes in Spark Structured Streaming.

