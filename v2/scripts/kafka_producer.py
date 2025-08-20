import json
import re
from faker import Faker
import random
import time
from datetime import datetime, timezone, timedelta
from uuid import uuid4

import psycopg2
from psycopg2.extras import RealDictCursor
from kafka import KafkaProducer

# NEW: Import get_effective_interval from our utility file
from v2.util.working_hours import get_effective_interval, is_within_working_hours

fake = Faker()

# Kafka configuration
KAFKA_BROKER = 'broker:29092'  # Standard Kafka broker address within Docker network
KAFKA_TOPIC = 'raw_orders_geospatial' # Updated topic name for V2

# Database configuration
DB_HOST = 'postgres'
DB_NAME = 'postgres'
DB_USER = 'airflow'
DB_PASSWORD = 'airflow'

# Initialize Kafka Producer
producer = KafkaProducer(
    bootstrap_servers=[KAFKA_BROKER],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

print("Kafka producer initialized.")
print('Change showing 1')
# --- NEW/UPDATED: Database Data Fetching ---
def fetch_db_data():
    """
    Fetches restaurant and customer data, along with restaurant operational configs and menu items,
    from the PostgreSQL database.
    """
    print('You want to fetch db data')
    conn = None
    restaurants_data = []
    customers_data = []
    menu_items_data = []
    try:
        conn = psycopg2.connect(host=DB_HOST, database=DB_NAME, user=DB_USER, password=DB_PASSWORD)
        cur = conn.cursor(cursor_factory=RealDictCursor)
        print("Database connected")

        # Fetch restaurants with all their new operational columns
        cur.execute("""
            SELECT
                id,
                restaurant_name,
                street,
                city,
                country,
                ST_AsText(delivery_boundary) AS delivery_boundary_wkt,
                working_hours,
                peak_hours,
                base_min_interval_seconds,
                base_max_interval_seconds
            FROM core.restaurants;
        """)
        restaurants_data = cur.fetchall()
        if not restaurants_data:
            print("WARNING: No restaurants found in the database. Please ensure 'seed.sql' has been run.")

        # Fetch customers with their locations as WKT
        cur.execute("SELECT id, name, email, ST_AsText(location) AS location_wkt FROM core.customers;")
        customers_data = cur.fetchall()
        if not customers_data:
            print("WARNING: No customers found in the database. Please ensure 'seed.sql' has been run.")

        # Fetch menu items
        cur.execute("SELECT id, restaurant_id, dish_name, description, price, image_url FROM core.menu_items;")
        menu_items_data = cur.fetchall()
        if not menu_items_data:
            print("WARNING: No menu items found in the database. Please ensure 'seed.sql' has been run.")

        cur.close()
    except Exception as e:
        print(f"Error fetching data from database: {e}")
        exit(1) # Exit if we can't get essential data
    finally:
        if conn:
            conn.close()
    return restaurants_data, customers_data, menu_items_data

# Fetch all necessary data once at startup
RESTAURANTS_DATA_DB, CUSTOMERS_DATA_DB, MENU_ITEMS_DATA_DB = fetch_db_data()

# Check if data was successfully fetched
if not RESTAURANTS_DATA_DB or not CUSTOMERS_DATA_DB or not MENU_ITEMS_DATA_DB:
    print("CRITICAL: Missing essential restaurant, customer, or menu item data. Producer cannot operate without it.")
    exit(1)

# NEW: Build a comprehensive restaurant_configs dictionary from DB data
restaurant_configs = {}
menu_items_by_restaurant = {}

# First, group menu items by restaurant_id
for item in MENU_ITEMS_DATA_DB:
    restaurant_id = item['restaurant_id']
    if restaurant_id not in menu_items_by_restaurant:
        menu_items_by_restaurant[restaurant_id] = []
    menu_items_by_restaurant[restaurant_id].append({
        "dish_id": item['id'],
        "name": item['dish_name'],
        "description": item['description'],
        "price": float(item['price']), # Convert Decimal to float
        "image_url": item['image_url']
    })

# Then, populate restaurant_configs with all details from DB
for res_db in RESTAURANTS_DATA_DB:
    res_id = res_db['id']
    restaurant_configs[res_id] = {
        "id": res_db['id'],
        "name": res_db['restaurant_name'],
        "street": res_db['street'],
        "city": res_db['city'],
        "country": res_db['country'],
        "delivery_boundary_wkt": res_db['delivery_boundary_wkt'],
        "working_hours": res_db['working_hours'],
        "peak_hours": res_db['peak_hours'],
        "base_min_interval_seconds": res_db['base_min_interval_seconds'],
        "base_max_interval_seconds": res_db['base_max_interval_seconds'],
        # Attach menu items dynamically
        "dishes": menu_items_by_restaurant.get(res_id, [])
    }

payment_methods = ["Credit Card", "Cash", "Debit Card", "Mobile Pay"]

def generate_mock_order():
    """
    Generates a single mock order record, picking real customer and restaurant IDs,
    and dynamically loading menu items from the fetched DB data.
    """
    if not RESTAURANTS_DATA_DB or not CUSTOMERS_DATA_DB:
        print("Error: Cannot generate order, restaurant or customer data is missing.")
        return None

    # Randomly pick an existing restaurant and customer from the fetched database data
    selected_restaurant_db = random.choice(RESTAURANTS_DATA_DB)
    selected_customer_db = random.choice(CUSTOMERS_DATA_DB)

    restaurant_id = selected_restaurant_db['id']
    customer_id = selected_customer_db['id']
    customer_location_wkt = selected_customer_db['location_wkt']

    # Get the complete restaurant configuration (including dishes) from the globally built dictionary
    restaurant_config = restaurant_configs.get(restaurant_id)
    if not restaurant_config or not restaurant_config['dishes']:
        print(f"Warning: No valid configuration or dishes found for restaurant ID {restaurant_id}. Skipping order generation.")
        return None

    # Select random dishes for the order from the dynamically loaded menu items
    items_to_add = random.sample(
        restaurant_config["dishes"],
        k=random.randint(1, min(len(restaurant_config["dishes"]), 3)) # Max 3 items for simplicity
    )
    
    # Format items to only include necessary details for the order payload
    items = []
    total_price = 0.0
    for item_data in items_to_add:
        quantity = random.randint(1, 2) # Random quantity per item
        items.append({
            "dish_id": item_data['dish_id'],
            "name": item_data['name'],
            "price": item_data['price'],
            "quantity": quantity
        })
        total_price += item_data['price'] * quantity

    # Parse customer location WKT string into latitude and longitude for the message
    try:
        # Use regex to find all number-like parts of the string, handling positive/negative floats and integers.
        coords = re.findall(r"[-+]?\d*\.\d+|[-+]?\d+", customer_location_wkt)
        if len(coords) != 2:
            raise ValueError("Could not find exactly two coordinates in WKT string")
        longitude, latitude = map(float, coords)
        print(longitude, latitude)
    except (ValueError, TypeError) as e:
        print(f"Error parsing WKT '{customer_location_wkt}': {e}. Skipping order.")
        return None

    return {
        "order_id": str(uuid4()),
        "customer_id": customer_id,
        "restaurant_id": restaurant_id,
        "order_timestamp": datetime.now(timezone.utc).isoformat(),
        "total_price": round(total_price, 2),
        "items": items,
        "payment_method": random.choice(payment_methods),
        "delivery_address": {
            "street": fake.street_address(),
            "city": restaurant_config["city"],
            "zip_code": fake.postcode(), # Generate a random zip code
            "country": restaurant_config["country"]
        },
        "customer_location": {"latitude": latitude, "longitude": longitude},
        "order_status": "pending",
    }

def produce_messages():
    """
    Continuously generates and sends mock order data to Kafka.
    Now dynamically pulls all restaurant and menu data from the database.
    """
    print(f"Starting Kafka producer, sending data to topic: {KAFKA_TOPIC} you are in v2")

    next_order_due_times = {}
    # Initialize next order time for each restaurant based on its DB ID and fetched config
    for res_id, res_config in restaurant_configs.items(): # Iterate over items to get both ID and config
        initial_interval = get_effective_interval(res_config, datetime.now(timezone.utc)) # Pass config directly
        if initial_interval == float('inf'):
            # Calculate time to next opening
            next_opening_hour = res_config["working_hours"]["start"]
            current_hour = datetime.now(timezone.utc).hour
            next_opening_time = datetime.now(timezone.utc).replace(hour=next_opening_hour, minute=0, second=0, microsecond=0)
            if next_opening_hour <= current_hour:
                next_opening_time += timedelta(days=1)
            next_order_due_times[res_id] = next_opening_time
        else:
            next_order_due_times[res_id] = datetime.now(timezone.utc) + timedelta(seconds=initial_interval)

    try:
        while True:
            current_time = datetime.now(timezone.utc)
            
            next_restaurant_id = None
            earliest_due_time = current_time + timedelta(days=365) 

            for res_id, due_time in next_order_due_times.items():
                if due_time < earliest_due_time:
                    earliest_due_time = due_time
                    next_restaurant_id = res_id
            
            if next_restaurant_id is None:
                time.sleep(1) 
                continue
            
            time_to_wait = (earliest_due_time - current_time).total_seconds()
            if time_to_wait > 0:
                time.sleep(time_to_wait)
            
            current_time = datetime.now(timezone.utc)

            # Get the restaurant config for the selected restaurant
            current_res_config = restaurant_configs.get(next_restaurant_id)

            if current_res_config and is_within_working_hours(current_time.hour, current_res_config["working_hours"]["start"], current_res_config["working_hours"]["end"]):
                order_data = generate_mock_order() # This now randomly picks from all valid restaurants/customers
                if order_data:
                    # Make sure the generated order's restaurant_id matches the one we decided to produce for
                    # (This logic might need refinement if 'generate_mock_order' always picks randomly without considering 'next_restaurant_id')
                    # For simplicity, we assume generate_mock_order will eventually produce for all restaurants.
                    producer.send(KAFKA_TOPIC, value=order_data)
                    print(f"Produced order: {order_data['order_id']} | Res ID: {order_data['restaurant_id']} | Cust ID: {order_data['customer_id']} | Status: {order_data['order_status']} | Order: {order_data['items']} at {current_time.strftime('%H:%M:%S')}")
                else:
                    print(f"Skipped production for an order (generation failed for an internal reason).")
            else:
                print(f"Skipping order for Restaurant ID {next_restaurant_id}. Outside working hours at {current_time.strftime('%H:%M:%S')}.")
            
            # Schedule the next order for this specific restaurant
            if next_restaurant_id in restaurant_configs:
                next_interval = get_effective_interval(restaurant_configs[next_restaurant_id], current_time) # Pass config directly
                if next_interval == float('inf'):
                    config = restaurant_configs[next_restaurant_id]
                    next_opening_hour = config["working_hours"]["start"]
                    next_opening_time = current_time.replace(minute=0, second=0, microsecond=0)
                    if next_opening_hour <= current_time.hour:
                        next_opening_time += timedelta(days=1)
                    next_opening_time = next_opening_time.replace(hour=next_opening_hour)
                    next_order_due_times[next_restaurant_id] = next_opening_time
                else:
                    next_order_due_times[next_restaurant_id] = current_time + timedelta(seconds=next_interval)
            else:
                print(f"Warning: Configuration for restaurant ID {next_restaurant_id} not found after DB fetch. Cannot schedule next order.")


    except KeyboardInterrupt:
        print("Producer stopped.")
    finally:
        producer.close()

if __name__ == "__main__":
    produce_messages()
