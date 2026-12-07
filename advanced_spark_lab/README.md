# Advanced Spark Structured Streaming

## Time, State, and Data Quality

### 1. Lab Overview

This lab explores advanced Spark Structured Streaming concepts using Kafka and a dirty JSON sensor-event dataset.

The application reads JSON events from Kafka, validates their fields, separates valid and invalid records, and performs event-time aggregations using tumbling, sliding, and session windows.

### 2. Dataset and Input

Input file:

`advanced_spark_lab/data/events_dirty.json`

The original dataset was not modified. The producer sends the original non-empty JSON lines to Kafka without changing their contents.

Kafka topic:

`advanced_events`

The event fields are:

- `device_id`
- `event_time`
- `temperature`
- `country`

The event-time field is `event_time`, and the aggregation grouping key is `device_id`.

### 3. Data Quality and Validation

The application parses incoming JSON records and checks:

- Malformed JSON
- Missing or invalid device IDs
- Missing event timestamps
- Invalid event-time values
- Missing temperatures
- Non-numeric temperatures
- The invalid temperature sentinel value `-999`
- Temperatures outside the accepted range of -50 to 60
- Missing countries
- Country values not included in the accepted country list

Device IDs are expected to follow the `sensor-<number>` format.

Invalid records are separated from valid records. The invalid output preserves the original payload and includes a rejection reason. A record can have more than one rejection reason.

Examples observed in the run:

| Source line | Problem |
|---:|---|
| 4 | Malformed JSON |
| 10 | Temperature is not numeric (`hot`) |
| 7 | Invalid temperature sentinel value (`-999`) |
| 14 | Missing temperature and invalid country |
| 19 | Invalid country value (`123`) |

Duplicate records are not removed by a deduplication operation.

### 4. Event Time and Watermark

The application parses the event timestamp and applies a 10-minute watermark:

`withWatermark("event_time", "10 minutes")`

The watermark helps Spark manage event-time state and determine when window results can be finalized.

The producer also sends a synthetic control event with timestamp `2025-12-17T14:00:00.000000`, followed by a deliberately old event with timestamp `2025-12-17T10:00:00.000000`.

**Late-event test limitation:** The current console output does not conclusively demonstrate that the deliberately late event was dropped. A `sensor-1` event appears in a sliding-window result covering `09:57–10:02`. Therefore, successful late-event rejection is not claimed as a verified result.

### 5. Tumbling Window Aggregation

Configuration:

- Window duration: 5 minutes
- Slide interval: 5 minutes
- Grouping key: `device_id`
- Aggregation: count

Each event belongs to a fixed, non-overlapping five-minute window.

Example from the actual console output:

| Window start | Window end | Device ID | Count |
|---|---|---|---:|
| 2025-12-17 12:10:00 | 2025-12-17 12:15:00 | sensor-47 | 1 |
| 2025-12-17 12:05:00 | 2025-12-17 12:10:00 | sensor-23 | 1 |
| 2025-12-17 12:00:00 | 2025-12-17 12:05:00 | sensor-36 | 1 |

### 6. Sliding Window Aggregation

Configuration:

- Window duration: 5 minutes
- Slide interval: 1 minute
- Grouping key: `device_id`
- Aggregation: count

Sliding windows overlap. An event can therefore contribute to multiple windows.

Example from the actual console output:

| Window start | Window end | Device ID | Count |
|---|---|---|---:|
| 2025-12-17 12:10:00 | 2025-12-17 12:15:00 | sensor-47 | 1 |
| 2025-12-17 11:37:00 | 2025-12-17 11:42:00 | sensor-27 | 1 |
| 2025-12-17 12:19:00 | 2025-12-17 12:24:00 | sensor-12 | 1 |

### 7. Session Window Aggregation

Configuration:

- Inactivity gap: 2 minutes
- Grouping key: `device_id`
- Aggregation: count

Events from the same device are grouped into sessions according to the inactivity gap.

Example from the actual console output:

| Session start | Session end | Device ID | Count |
|---|---|---|---:|
| 2025-12-17 12:28:07.067657 | 2025-12-17 12:30:07.067657 | sensor-26 | 1 |
| 2025-12-17 13:16:07.068820 | 2025-12-17 13:18:07.068820 | sensor-26 | 1 |
| 2025-12-17 11:38:07.064693 | 2025-12-17 11:40:07.064693 | sensor-27 | 1 |

### 8. Output Modes and Checkpoints

The streaming aggregations use append output mode. Separate checkpoint directories are configured for the invalid-record query and each aggregation:

- `checkpoints/invalid`
- `checkpoints/tumbling`
- `checkpoints/sliding`
- `checkpoints/session`

Separate checkpoints allow the streaming queries to maintain independent progress and state.

### 9. Experimental Results

The experiment produced console output for all three window types:

- Tumbling windows: 5-minute fixed windows
- Sliding windows: 5-minute windows updated every minute
- Session windows: 2-minute inactivity gap

The invalid-record query also identified malformed JSON and records with missing or invalid field values.

The full console output is saved in:

`advanced_spark_lab/results/run_output.txt`

The console tables display sample rows and may be truncated by Spark's console output settings.

### 10. Conclusion

This lab demonstrates how Kafka and Spark Structured Streaming can process JSON sensor events, validate incoming data, separate invalid records, and perform event-time aggregations.

The experiment successfully produced tumbling, sliding, and session window results. It also demonstrated data-quality checks and the use of a 10-minute event-time watermark. The late-event test was attempted, but its rejection was not conclusively verified in the recorded output.

## 11. Explicit Schema

The application defines an explicit JSON schema with the following fields:

| Field | Schema type | Purpose |
|---|---|---|
| device_id | String | Sensor grouping key |
| event_time | String | Original event timestamp |
| temperature | String | Temperature value, validated before aggregation |
| country | String | Country value, validated against the accepted list |
| _corrupt_record | String | Captures malformed JSON records |

The event timestamp is converted to a Spark timestamp for event-time processing. The grouping key for all three aggregations is device_id.

## 12. Rejected Data Example

One rejected record from the input was:

```text
THIS_IS_NOT_JSON
```

It was rejected because it is not valid JSON. The application classified it as malformed JSON and reported the missing required fields.

Another example was a record containing a temperature value of `-999`. It was rejected because -999 is an invalid temperature sentinel.

The original payload is retained in the invalid-record output together with the rejection reason. Invalid records are separated from valid records, allowing valid events to continue through the aggregation queries.

## 13. Window Experiments

The following are worked timestamp examples illustrating the expected behavior of each window type. They are not additional events claimed to exist in the original dataset. The assignment permits these examples when the source data does not contain suitable boundary or overlap cases.

### Experiment A — Tumbling window boundary

Configuration: five-minute tumbling windows.

Consider an event with timestamp `2025-12-17 12:15:00`.

It belongs to the interval:

`[12:15:00, 12:20:00)`

It does not belong to the preceding interval:

`[12:10:00, 12:15:00)`

The start of a window is inclusive and its end is exclusive. Therefore, an event exactly on a boundary belongs to the new window.

Each event belongs to only one tumbling window.

Use case: periodic reporting, such as counting sensor events every five minutes.

### Experiment B — Sliding window overlap

Configuration: five-minute window duration and one-minute slide.

Consider one event at `2025-12-17 12:10:30`.

It contributes to the following five overlapping windows:

- `[12:06:00, 12:11:00)`
- `[12:07:00, 12:12:00)`
- `[12:08:00, 12:13:00)`
- `[12:09:00, 12:14:00)`
- `[12:10:00, 12:15:00)`

The same event contributes to five counts because each window lasts five minutes, while a new window starts every minute.

Use case: continuously monitoring recent sensor activity.

### Experiment C — Session windows

Configuration: two-minute inactivity gap.

Consider three events belonging to the same device:

| Event time | Gap from previous event |
|---|---|
| 12:00 | — |
| 12:01 | 1 minute |
| 12:04 | 3 minutes |

With a two-minute inactivity gap, the first two events form one session. The third event starts a new session because the gap from the preceding event exceeds two minutes.

If the inactivity gap is increased to four minutes, all three events can form one session. A larger gap tends to merge sessions, while a smaller gap tends to split them.

This is a worked example of session behavior; the application was run with the required two-minute gap, but a second gap configuration was not separately executed.

Use case: identifying periods of continuous device activity separated by inactivity.

### Window comparison

| Window type | How events are grouped | Example use case |
|---|---|---|
| Tumbling | Fixed, non-overlapping intervals | Periodic reporting |
| Sliding | Overlapping time intervals | Continuous monitoring |
| Session | Groups separated by inactivity | Detecting activity sessions |

All three application queries use event time, the same grouping key (`device_id`), and count aggregation. Their window configurations are the main difference.

## 14. Watermark and Late-Event Experiment

The application uses a ten-minute event-time watermark.

The producer sends a synthetic control event with timestamp `2025-12-17T14:00:00.000000`, followed by a deliberately old event with timestamp `2025-12-17T10:00:00.000000`.

The old event would be considered late once Spark's watermark has advanced beyond its event time. The expected behavior is that sufficiently late data is excluded from stateful aggregation results.

However, the recorded output contains a `sensor-1` sliding-window result for `[09:57, 10:02)` with count 1. Therefore, this run does not conclusively demonstrate that the late event was dropped. Successful late-event rejection is not claimed.

The watermark helps Spark determine when event-time windows can be finalized and old aggregation state can be removed. It is not simply a limit on how long the application runs.

## 15. Output Modes and Checkpointing

The three window aggregation queries use append output mode with the console sink.

In append mode, a window result is emitted when Spark considers the window final, taking the watermark into account. This means results may not appear immediately after an event arrives.

Other output modes have different behavior:

- Append: emits finalized rows.
- Update: emits rows that have changed since the previous trigger, where supported.
- Complete: emits the entire result table, where supported.

Append was the working output mode used in the recorded experiment. Update and complete were not separately verified in this run.

Each query has an independent checkpoint directory:

- `advanced_spark_lab/checkpoints/invalid`
- `advanced_spark_lab/checkpoints/tumbling`
- `advanced_spark_lab/checkpoints/sliding`
- `advanced_spark_lab/checkpoints/session`

This keeps the progress and state of each streaming query separate.

## 16. Running the Application

Prerequisites: Docker, the Kafka container, Java 17, Python 3.9 or later, the project virtual environment, PySpark, and a compatible Spark Kafka connector.

From the project root, activate the virtual environment and configure Java:

```bash
source .venv/bin/activate
export JAVA_HOME=$(/usr/libexec/java_home -v 17)
```

Make sure the Kafka Docker container is running. If it is stopped, start it:

```bash
docker start kafka
```

In Terminal 1, start the Spark application:

```bash
python advanced_spark_lab/advanced_streaming.py
```

In Terminal 2, from the project root, activate the environment and run the producer:

```bash
source .venv/bin/activate
python advanced_spark_lab/send_dirty_events.py
```

The producer sends the original non-empty JSON lines to the `advanced_events` Kafka topic. The Spark application reads and processes these events.

The recorded console output is available at:

`advanced_spark_lab/results/run_output.txt`

