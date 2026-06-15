# AV Fleet Telemetry - Real-Time Stream Processing

## Course: ENGR 5785G: Real-time Data Analytics for IoT

**Scenario A: Autonomous Fleet Telemetry**

---

## Project Overview

This project implements a Spark Structured Streaming pipeline to detect sudden decelerations in connected vehicle streams that may indicate accidents or anomalies.

### Window Type Selection: Sliding Window

**Why Sliding Window (1 min / 10s)?**

The sliding window is ideal for this scenario because:

1. **Temporal Granularity**: Autonomous vehicles can experience rapid speed changes that need immediate detection. A 10-second slide interval provides near-real-time monitoring without overwhelming the system.

2. **Overlap for Continuity**: Unlike tumbling windows that are disjoint, sliding windows overlap, ensuring we don't miss speed transitions that occur at window boundaries.

3. **Accident Detection Relevance**: Traffic accidents often cause sudden decelerations within seconds. A 1-minute window captures enough data for reliable speed averaging while staying short enough to detect anomalies quickly.

4. **Balanced Trade-off**: The 1-minute duration provides sufficient samples per window (at typical GPS update rates of 1Hz), while the 10-second slide ensures we detect anomalies within one slide interval.

### State Requirements

The pipeline requires state in the following areas:

1. **Window State**: Spark maintains window state for aggregation (sum of speeds, count of readings per vehicle per window).

2. **Inter-Window State**: To detect speed drops between consecutive windows, we maintain state about the previous window's average speed per vehicle. This enables comparison between adjacent windows.

3. **Watermark State**: The watermark (`withWatermark("event_time", "2 minutes")`) maintains state to handle late-arriving data, ensuring events within the watermark threshold are correctly assigned to their time windows.

---

## Technical Implementation

### Requirements

- Python 3.8+
- Apache Spark 3.3+ (with Structured Streaming)
- Java 11+

### Project Structure

```
stream-processing-av/
├── README.md
├── src/
│   ├── data_simulator.py    # Streams CSV data to socket
│   ├── streaming_pipeline.py # Main Spark streaming code
│   └── speed_drop_udf.py    # Helper UDFs
├── data/
│   └── AV-GPS-Dataset-1.csv # Dataset (62,042 rows)
└── output/                  # Output directory
```

### Dataset

**AV-GPS-Dataset** from [GitHub](https://github.com/mehrab-abrar/AV-GPS-Dataset)

- **Source**: ACL-Rover (Autonomic Computing Lab GPS-guided Rover)
- **Records**: ~62,000 GPS navigation data points
- **Key Column**: `Velocity (m/s)` - Actual vehicle speed
- **Format**: CSV with 44 features

### Alert Condition

- **Threshold**: Speed drop > 20 km/h between consecutive 10-second windows
- **Output**: Vehicle ID, timestamps, current/previous speeds, speed drop magnitude

---

## How to Run

### Step 1: Install Dependencies

```bash
# Install PySpark
pip install pyspark==3.5.0

# Or using conda
conda install -c conda-forge pyspark
```

### Step 2: Start the Data Simulator

In one terminal, run the data simulator to stream CSV data to a socket:

```bash
cd /Users/pateldhruv/.minimax-agent/projects/21

python src/data_simulator.py \
    --port 9998 \
    --file data/AV-GPS-Dataset-1.csv \
    --batch-size 10 \
    --delay 0.5 \
    --vehicles 5
```

**Parameters:**
- `--port`: Socket port (default: 9999)
- `--file`: Input CSV file path
- `--batch-size`: Records per batch (default: 10)
- `--delay`: Delay between batches in seconds (default: 0.5)
- `--vehicles`: Number of virtual vehicles to simulate (default: 5)

### Step 3: Run the Spark Streaming Pipeline

In another terminal, start the Spark Structured Streaming job:

```bash
cd /Users/pateldhruv/.minimax-agent/projects/21

spark-submit \
    --master "local[*]" \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
    src/streaming_pipeline.py \
    --host localhost \
    --port 9999 \
    --mode console
```

**Or run directly with Python:**

```bash
python src/streaming_pipeline.py \
    --host localhost \
    --port 9999 \
    --mode console
```

### Step 4: View Alert Output

When a vehicle's average speed drops more than 20 km/h between consecutive windows, you'll see alerts like:

```
-------------------------------------------
Batch: 2024-01-15T10:30:20.000Z
-------------------------------------------
+----------+---------------------+---------------------+----------------------+-----------------------+---------------+---------------+
|vehicle_id|alert_window_start   |alert_window_end     |current_avg_speed_kmh |previous_avg_speed_kmh |speed_drop_kmh |alert_timestamp|
+----------+---------------------+---------------------+----------------------+-----------------------+---------------+---------------+
|VEHICLE_2 |2024-01-15 10:30:00  |2024-01-15 10:31:00  |15.5                  |42.3                   |26.8           |...            |
+----------+---------------------+---------------------+----------------------+-----------------------+---------------+---------------+
```

---

## Pipeline Architecture

```
┌─────────────────┐     Socket      ┌──────────────────────────────────────┐
│  CSV Data File  │ ──────────────► │  Data Simulator (data_simulator.py)  │
└─────────────────┘                 └──────────────────────────────────────┘
                                                    │
                                                    ▼ Socket (localhost:9999)
┌────────────────────────────────────────────────────────────────────────────┐
│                     Spark Structured Streaming                              │
│  ┌─────────────┐    ┌──────────────────┐    ┌─────────────────────────┐   │
│  │ readStream  │───►│ Sliding Window   │───►│ withWatermark (2 min)   │   │
│  │ (socket)    │    │ (1 min / 10 sec) │    │ + GroupBy VehicleID     │   │
│  └─────────────┘    └──────────────────┘    └─────────────────────────┘   │
│                                                          │                  │
│                                                          ▼                  │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │  Alert Condition: Speed Drop > 20 km/h                              │   │
│  │  - Compare consecutive windows per vehicle                          │   │
│  │  - Filter when abs(previous_speed - current_speed) > 20            │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                    │                                         │
│                                    ▼                                         │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │  Output: Console / Memory Table                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
└────────────────────────────────────────────────────────────────────────────┘
```

---

## Key Spark Structured Streaming Concepts Used

### 1. readStream with Socket Source

```python
raw_stream = (spark.readStream
    .format("socket")
    .option("host", host)
    .option("port", port)
    .schema(schema)
    .load())
```

### 2. Sliding Window Aggregation

```python
windowed_agg = (stream
    .withWatermark("event_time", "2 minutes")
    .groupBy(
        window(col("event_time"), "1 minute", "10 seconds"),
        col("VehicleID")
    )
    .agg(avg("Velocity_kmh").alias("avg_speed_kmh")))
```

### 3. State Management with Self-Join

To detect speed drops between consecutive windows:

```python
# Join current window with previous window for same vehicle
alerts = current.join(previous,
    (current.VehicleID == previous.VehicleID) &
    (current.rn == previous.rn + 1))
```

---

## Explanation: Why This Window Type and Where State is Required

### Why Sliding Window?

The sliding window with 1-minute duration and 10-second slide was chosen for the following reasons:

1. **Responsiveness**: The 10-second slide interval means we can detect anomalies within 10 seconds of their occurrence, which is critical for accident detection.

2. **Statistical Reliability**: A 1-minute window provides ~60 data points at 1Hz GPS update rate, giving statistically reliable speed averages.

3. **Continuous Monitoring**: Sliding windows overlap, so events near window boundaries aren't missed or counted twice artificially.

4. **Comparison Capability**: By comparing consecutive windows (10 seconds apart), we can detect rapid speed changes that indicate hard braking or accidents.

### Where State is Required

1. **Per-Window Aggregation State**: Spark maintains state for each (vehicle, window) combination containing:
   - Running sum of speeds
   - Count of readings
   - This state is used to compute average speed per vehicle per window

2. **Inter-Window Comparison State**: To detect speed drops between consecutive windows, we maintain:
   - Previous window's average speed per vehicle
   - Current window's average speed per vehicle
   - This enables the speed drop calculation

3. **Late Data Handling State (Watermark)**: The watermark maintains:
   - Timestamp of the oldest event not yet timed out
   - This allows late-arriving events (up to 2 minutes) to update correct windows

4. **Checkpoint State**: Spark's checkpoint directory maintains:
   - Query progress and offsets
   - Aggregate state for fault tolerance
   - Enablesexactly-once processing semantics

---

## Sample Output

When the pipeline detects a sudden deceleration:

```
ALERT: Sudden deceleration detected for VEHICLE_2 - Speed dropped 26.8 km/h between consecutive windows - Current speed: 15.5 km/h, Previous speed: 42.3 km/h
```

---

## Troubleshooting

### Socket Connection Issues

If you see "Connection refused" errors:
1. Ensure the simulator is running before starting the pipeline
2. Check the port number matches in both scripts
3. Try using `localhost` instead of IP address

### Memory Issues

If Spark runs out of memory:
```bash
spark-submit --driver-memory 2g --executor-memory 2g ...
```

### Checkpoint Errors

If checkpoint errors occur:
```bash
rm -rf /tmp/spark_checkpoint
# Restart the pipeline
```

---

## License

Dataset: [MIT License](https://github.com/mehrab-abrar/AV-GPS-Dataset/blob/main/LICENSE)

---

## References

- [Spark Structured Streaming Documentation](https://spark.apache.org/docs/latest/structured-streaming-programming-guide.html)
- [AV-GPS-Dataset](https://github.com/mehrab-abrar/AV-GPS-Dataset)
- [GPS-IDS: An Anomaly-based GPS Spoofing Attack Detection Framework](https://ieeexplore.ieee.org/document/9516458)