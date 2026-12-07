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
