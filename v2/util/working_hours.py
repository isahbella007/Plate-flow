import datetime
import random


def is_within_working_hours(current_hour, start_hour, end_hour):
    """Checks if current_hour is within the defined working hours."""
    if start_hour <= end_hour:
        return start_hour <= current_hour < end_hour
    else: # Handles overnight hours, e.g., 22:00 to 06:00
        return current_hour >= start_hour or current_hour < end_hour

def is_within_peak_hours(current_hour, peak_hours_list):
    """Checks if current_hour is within any of the defined peak hour ranges."""
    for peak_range in peak_hours_list:
        peak_start = peak_range["start"]
        peak_end = peak_range["end"]
        if is_within_working_hours(current_hour, peak_start, peak_end):
            return True
    return False

def get_effective_interval(restaurant_config: dict,  current_dt: datetime) -> float:
    """
    Calculates the dynamic order interval for a restaurant based on time and its specific config.
    """
    if not restaurant_config:
        return float('inf') # Invalid config, no orders

    current_hour = current_dt.hour

    # Access config values directly from the passed `restaurant_config` dictionary
    if not is_within_working_hours(current_hour, restaurant_config["working_hours"]["start"], restaurant_config["working_hours"]["end"]):
        return float('inf') # No orders outside working hours

    min_interval = restaurant_config["base_min_interval_seconds"]
    max_interval = restaurant_config["base_max_interval_seconds"]

    # Peak multiplier is now optional in the DB, so handle its absence
    peak_multiplier = restaurant_config.get("peak_multiplier", 1.0) # Default to 1.0 if not present

    if is_within_peak_hours(current_hour, restaurant_config["peak_hours"]):
        min_interval *= peak_multiplier
        max_interval *= peak_multiplier
    
    return random.uniform(min_interval, max_interval)