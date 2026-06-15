#!/bin/bash
# Run script for AV Fleet Telemetry Stream Processing

PROJECT_DIR="/Users/pateldhruv/.minimax-agent/projects/21"
DATA_FILE="$PROJECT_DIR/data/AV-GPS-Dataset-1.csv"
SIMULATOR_PORT=9999

echo "=============================================="
echo "AV Fleet Telemetry - Stream Processing"
echo "=============================================="

# Check if PySpark is installed
if ! python3 -c "import pyspark" 2>/dev/null; then
    echo "Installing PySpark..."
    pip install pyspark
fi

# Start data simulator in background
echo "Starting data simulator on port $SIMULATOR_PORT..."
python3 "$PROJECT_DIR/src/data_simulator.py" \
    --port $SIMULATOR_PORT \
    --file "$DATA_FILE" \
    --batch-size 10 \
    --delay 0.5 \
    --vehicles 5 &

SIMULATOR_PID=$!
echo "Simulator started with PID: $SIMULATOR_PID"

# Wait for simulator to start
sleep 2

# Run Spark streaming pipeline
echo ""
echo "Starting Spark streaming pipeline..."
python3 "$PROJECT_DIR/src/streaming_pipeline.py" \
    --host localhost \
    --port $SIMULATOR_PORT \
    --mode console

# Cleanup on exit
kill $SIMULATOR_PID 2>/dev/null
echo "Cleanup complete."