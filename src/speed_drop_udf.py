"""
Speed Drop Detection UDF for AV Fleet Telemetry

This module provides functions for detecting sudden speed drops
in vehicle telemetry streams using stateful processing.
"""

from pyspark.sql.types import DoubleType
from pyspark.sql.functions import udf
import json


@udf(DoubleType())
def calculate_speed_drop(current_speed, previous_speed):
    """
    Calculate the speed drop between two consecutive readings.

    Args:
        current_speed: Current speed in km/h
        previous_speed: Previous speed in km/h

    Returns:
        Speed drop (positive = deceleration) in km/h
    """
    if current_speed is None or previous_speed is None:
        return 0.0
    return previous_speed - current_speed


@udf(DoubleType())
def calculate_speed_drop_abs(current_speed, previous_speed):
    """
    Calculate the absolute speed drop between two consecutive readings.

    Args:
        current_speed: Current speed in km/h
        previous_speed: Previous speed in km/h

    Returns:
        Absolute speed drop in km/h
    """
    if current_speed is None or previous_speed is None:
        return 0.0
    return abs(previous_speed - current_speed)


@udf(DoubleType())
def meters_per_sec_to_kmh(meters_per_sec):
    """
    Convert speed from meters per second to kilometers per hour.

    Args:
        meters_per_sec: Speed in m/s

    Returns:
        Speed in km/h
    """
    if meters_per_sec is None:
        return 0.0
    return meters_per_sec * 3.6