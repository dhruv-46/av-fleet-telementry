#!/usr/bin/env python3
"""
Data Simulator for AV GPS Stream Processing
Reads from CSV and streams data to a socket for Spark Structured Streaming
"""

import socket
import time
import csv
import sys
import random
import argparse

def stream_data(socket_port, csv_file, batch_size=10, delay=0.5, num_vehicles=5):
    """
    Stream data to a socket in batches simulating multiple vehicles.

    Args:
        socket_port: Port number to bind the socket
        csv_file: Path to the input CSV file
        batch_size: Number of records per batch
        delay: Delay between batches in seconds
        num_vehicles: Number of virtual vehicles to simulate
    """
    # Create socket server
    server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server_socket.bind(('localhost', socket_port))
    server_socket.listen(1)

    print(f"[SIMULATOR] Waiting for Spark connection on port {socket_port}...")
    print(f"[SIMULATOR] Streaming {num_vehicles} vehicles with batch size {batch_size}")

    # Read CSV file
    with open(csv_file, 'r') as f:
        reader = csv.DictReader(f)
        headers = reader.fieldnames

        # Add Vehicle ID to headers
        output_headers = ['VehicleID', 'Timestamp'] + headers

        conn, addr = server_socket.accept()
        print(f"[SIMULATOR] Connected by {addr}")

        try:
            row_count = 0
            vehicle_idx = 0
            batch_data = []

            for row in reader:
                # Assign vehicle ID (cycling through num_vehicles)
                vehicle_id = f"VEHICLE_{vehicle_idx % num_vehicles}"

                # Create timestamp
                timestamp = time.strftime('%Y-%m-%d %H:%M:%S')

                # Build output row
                output_row = [vehicle_id, timestamp] + [row[h] for h in headers]
                batch_data.append(','.join(output_row))

                vehicle_idx += 1
                row_count += 1

                # Send batch when batch_size is reached
                if len(batch_data) >= batch_size:
                    data_to_send = '\n'.join(batch_data) + '\n'
                    try:
                        conn.sendall(data_to_send.encode('utf-8'))
                        print(f"[SIMULATOR] Sent batch of {len(batch_data)} records (total: {row_count})")
                    except BrokenPipeError:
                        print("[SIMULATOR] Spark disconnected, waiting for new connection...")
                        conn.close()
                        conn, addr = server_socket.accept()
                        print(f"[SIMULATOR] Connected by {addr}")
                        conn.sendall(data_to_send.encode('utf-8'))

                    batch_data = []
                    time.sleep(delay)

                # Progress indicator
                if row_count % 1000 == 0:
                    print(f"[SIMULATOR] Processed {row_count} records...")

            # Send remaining data
            if batch_data:
                data_to_send = '\n'.join(batch_data) + '\n'
                try:
                    conn.sendall(data_to_send.encode('utf-8'))
                    print(f"[SIMULATOR] Sent final batch of {len(batch_data)} records")
                except:
                    pass

        except KeyboardInterrupt:
            print("\n[SIMULATOR] Interrupted by user")
        finally:
            conn.close()
            server_socket.close()
            print(f"[SIMULATOR] Total records streamed: {row_count}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description='Stream AV GPS data to socket')
    parser.add_argument('--port', type=int, default=9999, help='Socket port (default: 9999)')
    parser.add_argument('--file', type=str, default='data/AV-GPS-Dataset-1.csv',
                        help='Input CSV file path')
    parser.add_argument('--batch-size', type=int, default=10,
                        help='Records per batch (default: 10)')
    parser.add_argument('--delay', type=float, default=0.5,
                        help='Delay between batches in seconds (default: 0.5)')
    parser.add_argument('--vehicles', type=int, default=5,
                        help='Number of virtual vehicles (default: 5)')

    args = parser.parse_args()

    stream_data(args.port, args.file, args.batch_size, args.delay, args.vehicles)