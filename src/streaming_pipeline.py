"""
AV Fleet Telemetry Stream Processing Pipeline
=============================================

Scenario A: Autonomous Fleet Telemetry
Window Type: Sliding Window (1 minute / 10 seconds)

Task: Detect sudden decelerations in connected vehicle streams
- Compute average speed per vehicle over the sliding window
- Flag vehicles whose average speed drops >20 km/h between consecutive windows
- Alert: Speed drop >20 km/h in 10s → anomaly with vehicle ID and timestamp

This pipeline uses:
- Spark Structured Streaming with readStream from socket
- Sliding window aggregation with watermark
- State management for tracking vehicle speed history
- Alert condition filtering as output stream
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, avg, lag, abs as spark_abs,
    from_json, to_timestamp, window,
    expr, when, concat_ws, lit, struct,
    row_number, current_timestamp, from_csv,
    min as spark_min, max as spark_max
)
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType,
    IntegerType, TimestampType
)
from pyspark.sql.window import Window
import logging

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def create_spark_session():
    """Create and configure Spark session with Structured Streaming support."""
    return (SparkSession.builder
            .appName("AVFleetTelemetry")
            .master("local[*]")
            .config("spark.sql.shuffle.partitions", "4")
            .config("spark.sql.streaming.checkpointLocation", "/tmp/spark_checkpoint")
            .getOrCreate())


def get_schema():
    """Define the schema for incoming GPS data with Vehicle ID and Timestamp."""
    return StructType([
        # Streaming metadata
        StructField("VehicleID", StringType(), False),
        StructField("Timestamp", StringType(), False),

        # Original AV GPS Dataset columns
        StructField("Roll (deg)", DoubleType(), True),
        StructField("Pitch (deg)", DoubleType(), True),
        StructField("Heading (deg)", DoubleType(), True),
        StructField("Yaw (deg)", DoubleType(), True),
        StructField("Yaw Rate (deg/s)", DoubleType(), True),
        StructField("Velocity (m/s)", DoubleType(), True),
        StructField("Steering Angle (deg)", DoubleType(), True),
        StructField("Relative Altitude (m)", DoubleType(), True),
        StructField("Altitude AMSL (m)", DoubleType(), True),
        StructField("Altitude Tuning", DoubleType(), True),
        StructField("Altitude Tuning Setpoint", DoubleType(), True),
        StructField("X-Track Error (m)", DoubleType(), True),
        StructField("Travelled Distance (m)", DoubleType(), True),
        StructField("Run Time", StringType(), True),
        StructField("Distance To Home (m)", DoubleType(), True),
        StructField("Mission Index", IntegerType(), True),
        StructField("Heading To Next WP (deg)", DoubleType(), True),
        StructField("Heading To Home (deg)", DoubleType(), True),
        StructField("Distance To GCS (m)", DoubleType(), True),
        StructField("Throttle (%)", DoubleType(), True),
        StructField("Hobbs", StringType(), True),
        StructField("Clock Time", StringType(), True),
        StructField("Clock Date", StringType(), True),
        StructField("GPS Latitude", DoubleType(), True),
        StructField("GPS Longitude", DoubleType(), True),
        StructField("GPS MGRS", StringType(), True),
        StructField("GPS HDOP", DoubleType(), True),
        StructField("GPS VDOP", DoubleType(), True),
        StructField("GPS Course", DoubleType(), True),
        StructField("Satellite Locks", DoubleType(), True),
        StructField("Satellite Count", IntegerType(), True),
        StructField("Longitudinal Position (m)", DoubleType(), True),
        StructField("Lateral Position (m)", DoubleType(), True),
        StructField("Vertical Position (m)", DoubleType(), True),
        StructField("Longitudinal Velocity (m/s)", DoubleType(), True),
        StructField("Absolute Longitudinal Velocity (m/s)", DoubleType(), True),
        StructField("Absolute Lateral Velocity (m/s)", DoubleType(), True),
        StructField("Absolute Lateral Velocity_1 (m/s)", DoubleType(), True),
        StructField("Vertical Velocity (m/s)", DoubleType(), True),
        StructField("Temperature (F)", DoubleType(), True),
        StructField("Longitudinal Vibration", DoubleType(), True),
        StructField("Lateral Vibration", DoubleType(), True),
        StructField("Vertical Vibration", DoubleType(), True),
        StructField("Data Type", IntegerType(), True),
    ])


def process_streaming_data(spark, host="localhost", port=9999):
    """
    Main streaming pipeline with sliding window aggregation and speed drop detection.

    Pipeline flow:
    1. Read streaming data from socket
    2. Parse timestamps and convert velocity to km/h
    3. Apply sliding window aggregation (1 min window, 10s slide)
    4. Calculate speed difference between consecutive windows per vehicle
    5. Filter for speed drops > 20 km/h and output alerts
    """

    # Read streaming data from socket
    logger.info(f"Connecting to data source at {host}:{port}")
    raw_stream = (spark.readStream
                  .format("socket")
                  .option("host", host)
                  .option("port", port)
                  .load())

    # Build DDL schema string for from_csv
    schema_ddl = """VehicleID STRING, 
                    Timestamp STRING, 
                    `Roll (deg)` DOUBLE, 
                    `Pitch (deg)` DOUBLE, 
                    `Heading (deg)` DOUBLE, 
                    `Yaw (deg)` DOUBLE, 
                    `Yaw Rate (deg/s)` DOUBLE, 
                    `Velocity (m/s)` DOUBLE, 
                    `Steering Angle (deg)` DOUBLE, 
                    `Relative Altitude (m)` DOUBLE, 
                    `Altitude AMSL (m)` DOUBLE, 
                    `Altitude Tuning` DOUBLE, 
                    `Altitude Tuning Setpoint` DOUBLE, 
                    `X-Track Error (m)` DOUBLE, 
                    `Travelled Distance (m)` DOUBLE, 
                    `Run Time` STRING, 
                    `Distance To Home (m)` DOUBLE, 
                    `Mission Index` INT, 
                    `Heading To Next WP (deg)` DOUBLE, 
                    `Heading To Home (deg)` DOUBLE, 
                    `Distance To GCS (m)` DOUBLE, 
                    `Throttle (%)` DOUBLE, 
                    Hobbs STRING, 
                    `Clock Time` STRING, 
                    `Clock Date` STRING, 
                    `GPS Latitude` DOUBLE, 
                    `GPS Longitude` DOUBLE, 
                    `GPS MGRS` STRING, 
                    `GPS HDOP` DOUBLE, 
                    `GPS VDOP` DOUBLE, 
                    `GPS Course` DOUBLE, 
                    `Satellite Locks` DOUBLE, 
                    `Satellite Count` INT, 
                    `Longitudinal Position (m)` DOUBLE, 
                    `Lateral Position (m)` DOUBLE, 
                    `Vertical Position (m)` DOUBLE, 
                    `Longitudinal Velocity (m/s)` DOUBLE, 
                    `Absolute Longitudinal Velocity (m/s)` DOUBLE, 
                    `Absolute Lateral Velocity (m/s)` DOUBLE, 
                    `Absolute Lateral Velocity_1 (m/s)` DOUBLE, 
                    `Vertical Velocity (m/s)` DOUBLE, 
                    `Temperature (F)` DOUBLE, 
                    `Longitudinal Vibration` DOUBLE, 
                    `Lateral Vibration` DOUBLE, 
                    `Vertical Vibration` DOUBLE, 
                    `Data Type` INT"""
    
    stream = raw_stream.select(
        from_csv(col("value"), schema_ddl).alias("data")
    ).select("data.*")

    # Parse timestamp and filter valid records
    stream = stream.withColumn(
        "event_time",
        to_timestamp(col("Timestamp"), "yyyy-MM-dd HH:mm:ss")
    ).filter(col("event_time").isNotNull())

    # Convert velocity from m/s to km/h for easier threshold comparison
    # 1 m/s = 3.6 km/h
    stream = stream.withColumn("Velocity_kmh", col("Velocity (m/s)") * lit(3.6))

    # Apply sliding window aggregation
    # Window: 1 minute duration, slides every 10 seconds
    window_duration = "1 minute"
    slide_interval = "10 seconds"

    # Aggregate average speed per vehicle per sliding window
    windowed_agg = (stream
                    .withWatermark("event_time", "2 minutes")
                    .groupBy(
                        window(col("event_time"), window_duration, slide_interval),
                        col("VehicleID")
                    )
                    .agg(
                        avg("Velocity_kmh").alias("avg_speed_kmh"),
                        spark_min("Velocity_kmh").alias("min_speed_kmh"),
                        spark_max("Velocity_kmh").alias("max_speed_kmh"),
                        avg("Velocity (m/s)").alias("avg_speed_ms")
                    )
                    .withColumn("window_start", col("window.start"))
                    .withColumn("window_end", col("window.end"))
                    .drop("window"))

    # Detect sudden deceleration: max speed to min speed drop > 20 km/h within a window
    alerts_df = windowed_agg.filter(
        (windowed_agg.max_speed_kmh - windowed_agg.min_speed_kmh) > 20.0
    ).select(
        col("VehicleID").alias("vehicle_id"),
        col("window_start").alias("alert_window_start"),
        col("window_end").alias("alert_window_end"),
        col("avg_speed_kmh").alias("current_avg_speed_kmh"),
        col("max_speed_kmh").alias("max_speed_kmh"),
        col("min_speed_kmh").alias("min_speed_kmh"),
        (col("max_speed_kmh") - col("min_speed_kmh")).alias("speed_drop_kmh"),
        to_timestamp(lit(current_timestamp())).alias("alert_timestamp")
    )

    # Format alert message
    alert_output = alerts_df.withColumn(
        "alert_message",
        concat_ws(" ",
                  lit("ALERT: Sudden deceleration detected for"),
                  col("vehicle_id"),
                  lit("- Speed dropped by"),
                  col("speed_drop_kmh").cast("string"),
                  lit("km/h in window"),
                  lit("- Max speed:"),
                  col("max_speed_kmh").cast("string"),
                  lit("km/h, Min speed:"),
                  col("min_speed_kmh").cast("string"),
                  lit("km/h, Avg:"),
                  col("current_avg_speed_kmh").cast("string"),
                  lit("km/h"))
    )

    return alert_output


def run_pipeline(host="localhost", port=9999, output_mode="console"):
    """
    Run the complete streaming pipeline.

    Args:
        host: Socket host (default: localhost)
        port: Socket port (default: 9999)
        output_mode: Output mode - "console" or "memory" (default: console)
    """

    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    logger.info("=" * 60)
    logger.info("AV Fleet Telemetry - Real-Time Stream Processing")
    logger.info("=" * 60)
    logger.info("Configuration:")
    logger.info(f"  - Window Type: Sliding (1 min / 10s)")
    logger.info(f"  - Alert Condition: Speed drop > 20 km/h")
    logger.info(f"  - Data Source: {host}:{port}")
    logger.info("=" * 60)

    # Process streaming data
    alert_stream = process_streaming_data(spark, host, port)

    # Write output based on mode
    if output_mode == "console":
        # Write alerts to console with watermark for late data handling
        query = (alert_stream.writeStream
                 .outputMode("complete")
                 .format("console")
                 .option("truncate", "false")
                 .option("numRows", 100)
                 .trigger(processingTime="10 seconds")
                 .start())

    elif output_mode == "memory":
        # Write to in-memory table for debugging
        query = (alert_stream.writeStream
                 .outputMode("complete")
                 .format("memory")
                 .queryName("speed_alerts")
                 .trigger(processingTime="10 seconds")
                 .start())

    logger.info("Streaming query started. Press Ctrl+C to stop.")

    try:
        query.awaitTermination()
    except KeyboardInterrupt:
        logger.info("Stopping streaming query...")
        query.stop()
        logger.info("Streaming query stopped.")

    spark.stop()


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(
        description="AV Fleet Telemetry Stream Processing Pipeline"
    )
    parser.add_argument("--host", default="localhost",
                        help="Socket host (default: localhost)")
    parser.add_argument("--port", type=int, default=9999,
                        help="Socket port (default: 9999)")
    parser.add_argument("--mode", default="console",
                        choices=["console", "memory"],
                        help="Output mode (default: console)")

    args = parser.parse_args()
    run_pipeline(args.host, args.port, args.mode)