

from datetime import datetime, timezone, timedelta
import json
import random
import time
from uuid import uuid4
from faker import Faker

from kafka import KafkaProducer

# Initialize Faker for realistic data
fake = Faker()

# Kafka configuration
KAFKA_BROKER = 'broker:29092'  # Or 'broker:9092' if running producer inside Docker network
KAFKA_TOPIC = 'raw_orders'

# Initialize Kafka Producer
producer = KafkaProducer(
    bootstrap_servers=[KAFKA_BROKER],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

print(f"Kafka initialized")
existing_customer_ids = []
NEW_CUSTOMER_PROBABILITY = 0.2  # 20% chance of a new customer, 80% of repeat

restaurant_configs = {
    "restaurant_A": { # A busy restaurant, open most of the day with lunch/dinner peaks
        "city": "New York",
        "country": "USA",
        "dishes": [
            {"name": "Classic Burger", "price": 12.50, "quantity": 1},
            {"name": "Cheese Fries", "price": 4.00, "quantity": 1},
            {"name": "Milkshake", "price": 6.00, "quantity": 1},
            {"name": "Hot Dog", "price": 9.00, "quantity": 1},
            {"name": "Caesar Salad", "price": 10.50, "quantity": 1},
            {"name": "Buffalo Wings", "price": 11.00, "quantity": 8},
            {"name": "Fish & Chips", "price": 15.00, "quantity": 1},
            {"name": "Chicken Sandwich", "price": 13.50, "quantity": 1},
            {"name": "Onion Rings", "price": 5.50, "quantity": 1},
            {"name": "Apple Pie", "price": 7.00, "quantity": 1},
            {"name": "Grilled Cheese", "price": 8.50, "quantity": 1},
            {"name": "Chocolate Brownie", "price": 6.50, "quantity": 1}
        ],
        "working_hours": {"start": 9, "end": 24}, # 9 AM to 00 AM (midnight next day)
        "peak_hours": [{"start": 12, "end": 14}, {"start": 18, "end": 21}], # Lunch and Dinner rush
        "peak_multiplier": 0.3, # Orders come ~3x faster during peak (interval becomes 30% of base)
        "base_min_interval_seconds": 30, # Base: 30-90 seconds per order
        "base_max_interval_seconds": 90
    },
    "restaurant_B": { # A moderately busy restaurant, primarily lunch focused
        "city": "Los Angeles",
        "country": "USA",
        "dishes": [
            {"name": "Vegan Taco", "price": 4.50, "quantity": 2},
            {"name": "Quesadilla", "price": 8.00, "quantity": 1},
            {"name": "Burrito Bowl", "price": 11.50, "quantity": 1},
            {"name": "Avocado Toast", "price": 9.00, "quantity": 1},
            {"name": "Chicken Burrito", "price": 12.00, "quantity": 1},
            {"name": "Veggie Wrap", "price": 7.50, "quantity": 1},
            {"name": "Nachos", "price": 10.00, "quantity": 1},
            {"name": "Smoothie Bowl", "price": 8.50, "quantity": 1},
            {"name": "Fish Tacos", "price": 13.00, "quantity": 2},
            {"name": "Black Bean Soup", "price": 6.50, "quantity": 1},
            {"name": "Churros", "price": 5.00, "quantity": 3}
        ],
        "working_hours": {"start": 12, "end": 17}, # 12 PM to 5 PM
        "peak_hours": [{"start": 12, "end": 14}], # Lunch peak
        "peak_multiplier": 0.2,
        "base_min_interval_seconds": 60, # Base: 1-3 minutes per order
        "base_max_interval_seconds": 180
    },
    "restaurant_C": { # A slower restaurant, primarily evening focused
        "city": "Chicago",
        "country": "USA",
        "dishes": [
            {"name": "Deep Dish Pizza (Slice)", "price": 7.00, "quantity": 1},
            {"name": "Italian Beef Sandwich", "price": 13.00, "quantity": 1},
            {"name": "Cheesecake", "price": 6.50, "quantity": 1},
            {"name": "Chicago Hot Dog", "price": 8.50, "quantity": 1},
            {"name": "Garlic Bread", "price": 4.50, "quantity": 1},
            {"name": "Minestrone Soup", "price": 5.50, "quantity": 1},
            {"name": "Lasagna", "price": 16.00, "quantity": 1},
            {"name": "Tiramisu", "price": 7.50, "quantity": 1},
            {"name": "Mozzarella Sticks", "price": 8.00, "quantity": 6},
            {"name": "Chicken Parmigiana", "price": 18.00, "quantity": 1},
            {"name": "Italian Sausage", "price": 12.00, "quantity": 1},
            {"name": "Cannoli", "price": 4.00, "quantity": 2},
            {"name": "Antipasto Salad", "price": 11.00, "quantity": 1},
            {"name": "Giardiniera", "price": 3.50, "quantity": 1}
        ],
        "working_hours": {"start": 17, "end": 23}, # 5 PM to 11 PM
        "peak_hours": [{"start": 19, "end": 22}], # Dinner peak
        "peak_multiplier": 0.4,
        "base_min_interval_seconds": 45, # Base: 45-120 seconds per order
        "base_max_interval_seconds": 120
    },
    "restaurant_D": { # A 24/7 diner with breakfast and late-night peaks
        "city": "Houston",
        "country": "USA",
        "dishes": [
            {"name": "BBQ Ribs", "price": 18.00, "quantity": 1},
            {"name": "Brisket Sandwich", "price": 14.00, "quantity": 1},
            {"name": "Coleslaw", "price": 3.00, "quantity": 1},
            {"name": "Pulled Pork Platter", "price": 16.50, "quantity": 1},
            {"name": "Mac and Cheese", "price": 6.00, "quantity": 1},
            {"name": "Cornbread", "price": 2.50, "quantity": 2},
            {"name": "Smoked Sausage", "price": 11.00, "quantity": 1},
            {"name": "Loaded Baked Potato", "price": 8.50, "quantity": 1},
            {"name": "Pecan Pie", "price": 5.50, "quantity": 1},
            {"name": "BBQ Chicken", "price": 15.00, "quantity": 1},
            {"name": "Jalapeño Poppers", "price": 7.50, "quantity": 6},
            {"name": "Pickles", "price": 2.00, "quantity": 1},
            {"name": "Sweet Tea", "price": 3.50, "quantity": 1}
        ],
        "working_hours": {"start": 0, "end": 24}, # 24 hours
        "peak_hours": [{"start": 7, "end": 9}, {"start": 23, "end": 2}], # Breakfast and late night peaks
        "peak_multiplier": 0.5,
        "base_min_interval_seconds": 20, # Base: 20-60 seconds per order
        "base_max_interval_seconds": 60
    },
}

payment_methods = ["Credit Card", "Cash", "Debit Card", "Mobile Pay"]

# Define order statuses with weights
order_statuses_weighted = [
    ("pending", 0.2),    # 70% chance of being pending
    ("delivered", 0.7),  # 20% chance of being delivered
    ("cancelled", 0.1)   # 10% chance of being cancelled
]
statuses, weights = zip(*order_statuses_weighted)

def get_customer_id():
    """Returns an existing customer ID or generates a new one."""
    global existing_customer_ids
    if not existing_customer_ids or random.random() < NEW_CUSTOMER_PROBABILITY:
        new_id = str(uuid4())
        existing_customer_ids.append(new_id)
        if len(existing_customer_ids) > 1000:
            existing_customer_ids = random.sample(existing_customer_ids, 500)
        return new_id
    else:
        return random.choice(existing_customer_ids)

def is_within_working_hours(current_hour, start_hour, end_hour):
    """Checks if current_hour is within the defined working hours."""
    if start_hour <= end_hour: # e.g., 9 to 24 (9AM to midnight)
        return start_hour <= current_hour < end_hour
    else: # e.g., 23 to 2 (11PM to 2AM next day)
        return current_hour >= start_hour or current_hour < end_hour

def is_within_peak_hours(current_hour, peak_hours_list):
    """Checks if current_hour is within any of the defined peak hour ranges."""
    for peak_range in peak_hours_list:
        peak_start = peak_range["start"]
        peak_end = peak_range["end"]
        if is_within_working_hours(current_hour, peak_start, peak_end):
            return True
    return False

def get_effective_interval(restaurant_id, current_dt):
    """Calculates the dynamic order interval for a restaurant based on time."""
    config = restaurant_configs[restaurant_id]
    current_hour = current_dt.hour

    # If outside working hours, return an extremely long interval so no orders are generated
    if not is_within_working_hours(current_hour, config["working_hours"]["start"], config["working_hours"]["end"]):
        return float('inf') # Return infinity, meaning this restaurant won't produce now

    min_interval = config["base_min_interval_seconds"]
    max_interval = config["base_max_interval_seconds"]

    if is_within_peak_hours(current_hour, config["peak_hours"]):
        min_interval *= config["peak_multiplier"]
        max_interval *= config["peak_multiplier"]
    
    return random.uniform(min_interval, max_interval)

def generate_mock_order(restaurant_id, restaurant_info):
    """Generates a single mock order record for a specific restaurant."""
    items = random.sample(restaurant_info["dishes"], k=random.randint(1, len(restaurant_info["dishes"])))
    
    total_price = sum(item['price'] * item['quantity'] for item in items)

    return {
        "order_id": str(uuid4()),
        "customer_id": get_customer_id(),
        "restaurant_id": restaurant_id,
        "order_timestamp": datetime.now(timezone.utc).isoformat(),
        "total_price": round(total_price, 2),
        "items": items,
        "payment_method": random.choice(payment_methods),
        "delivery_address": {
            "street": fake.street_address(),
            "city": restaurant_info["city"],
            "zip_code": fake.postcode(),
            "country": restaurant_info["country"]
        },
        "order_status": random.choices(statuses, weights=weights, k=1)[0],
    }

def produce_messages():
    """Continuously generates and sends mock order data to Kafka with per-restaurant frequency and working hours."""
    print(f"Starting Kafka producer, sending data to topic: {KAFKA_TOPIC}")

    # Initialize next order time for each restaurant
    # This stores the absolute time (datetime object) when the next order for a restaurant is due.
    next_order_due_times = {}
    for res_id in restaurant_configs:
        # For initial setup, calculate an initial interval based on current time
        initial_interval = get_effective_interval(res_id, datetime.now(timezone.utc))
        if initial_interval == float('inf'): # If outside working hours, push far into future
             # Calculate time to next opening
            config = restaurant_configs[res_id]
            current_hour = datetime.now(timezone.utc).hour
            # Simple jump to next opening hour - assumes opening is always later today or tomorrow
            next_opening_hour = config["working_hours"]["start"]
            if next_opening_hour <= current_hour: # If opening is already passed today, open tomorrow
                next_opening_time = datetime.now(timezone.utc).replace(hour=next_opening_hour, minute=0, second=0, microsecond=0) + timedelta(days=1)
            else:
                next_opening_time = datetime.now(timezone.utc).replace(hour=next_opening_hour, minute=0, second=0, microsecond=0)
            next_order_due_times[res_id] = next_opening_time # Next order is due at opening
        else:
            next_order_due_times[res_id] = datetime.now(timezone.utc) + timedelta(seconds=initial_interval)

    try:
        while True:
            current_time = datetime.now(timezone.utc)
            
            # Find the restaurant whose order is due earliest
            next_restaurant_id = None
            # Initialize with a time far in the future
            earliest_due_time = current_time + timedelta(days=365) 

            for res_id, due_time in next_order_due_times.items():
                if due_time < earliest_due_time:
                    earliest_due_time = due_time
                    next_restaurant_id = res_id
            
            if next_restaurant_id is None:
                # This should ideally not happen if restaurant_configs is not empty
                time.sleep(1) 
                continue

            # Calculate how long to wait until the earliest order is due
            time_to_wait = (earliest_due_time - current_time).total_seconds()
            if time_to_wait > 0:
                time.sleep(time_to_wait)
            
            # Re-evaluate current time after sleeping
            current_time = datetime.now(timezone.utc)

            # Generate and send the order for the selected restaurant
            restaurant_info = restaurant_configs[next_restaurant_id]
            # Double-check if still within working hours just before generating
            if is_within_working_hours(current_time.hour, restaurant_info["working_hours"]["start"], restaurant_info["working_hours"]["end"]):
                order_data = generate_mock_order(next_restaurant_id, restaurant_info)
                producer.send(KAFKA_TOPIC, value=order_data)
                print(f"Produced order: {order_data['order_id']} for {order_data['restaurant_id']} with status: {order_data['order_status']} at {current_time.strftime('%H:%M:%S')}")
            else:
                print(f"Skipping order for {next_restaurant_id}. Outside working hours at {current_time.strftime('%H:%M:%S')}.")

            # Schedule the next order for this specific restaurant
            # Calculate the next interval from the current time, considering working/peak hours
            next_interval = get_effective_interval(next_restaurant_id, current_time)
            if next_interval == float('inf'): # Still outside working hours
                config = restaurant_configs[next_restaurant_id]
                next_opening_hour = config["working_hours"]["start"]
                next_opening_time = current_time.replace(minute=0, second=0, microsecond=0)
                if next_opening_hour <= current_time.hour: # Already passed opening today, or open until next day
                     next_opening_time = next_opening_time + timedelta(days=1)
                next_opening_time = next_opening_time.replace(hour=next_opening_hour)
                next_order_due_times[next_restaurant_id] = next_opening_time
            else:
                next_order_due_times[next_restaurant_id] = current_time + timedelta(seconds=next_interval)

    except KeyboardInterrupt:
        print("Producer stopped.")
    finally:
        producer.close()

if __name__ == "__main__":
    produce_messages()