
import json
import os
import time

from kafka import KafkaConsumer
import psycopg2

from v2.config.db_connection import create_db_connection

# --- Configuration ---
# It's good practice to use environment variables for configuration.
# This makes the script flexible for different environments (dev, prod).
KAFKA_BROKER = os.environ.get('KAFKA_BROKER', 'broker:29092')
KAFKA_TOPIC = os.environ.get('KAFKA_TOPIC', 'raw_orders_geospatial')



def create_kafka_consumer():
    """Creates and returns a Kafka consumer configured to connect to the broker."""
    while True:
        try:
            consumer = KafkaConsumer(
                KAFKA_TOPIC,
                bootstrap_servers=[KAFKA_BROKER],
                auto_offset_reset='earliest',  # Start reading at the earliest message if consumer is new
                group_id='bronze_layer_ingestors', # All instances of this script will be part of the same group
                value_deserializer=lambda x: json.loads(x.decode('utf-8'))
            )
            print("Kafka Consumer connected successfully.")
            return consumer
        except Exception as e:
            print(f"Could not connect to Kafka broker at {KAFKA_BROKER}. Retrying in 5 seconds... Error: {e}")
            time.sleep(5)



def consume_and_write():
    """
    Connects to Kafka, consumes messages, and writes them to the Bronze PostgreSQL table.
    """
    consumer = create_kafka_consumer()
    db_conn = create_db_connection()
    
    try:
        cur = db_conn.cursor()
        print(f"Listening for messages on topic '{KAFKA_TOPIC}'...")

        for message in consumer:
            order_data = message.value
            order_id = order_data.get('order_id')
            print(f"Received order: {order_id}")

            # --- Prepare data for insertion ---
            customer_id = order_data.get('customer_id')
            restaurant_id = order_data.get('restaurant_id')
            order_status = order_data.get('order_status', 'pending')
            # The entire original message is stored in the JSONB column
            order_details_json = json.dumps(order_data)

            # Create the WKT for the delivery location POINT from the customer's location
            lat = order_data.get('customer_location', {}).get('latitude')
            lon = order_data.get('customer_location', {}).get('longitude')
            
            delivery_location_wkt = None
            if lat is not None and lon is not None:
                delivery_location_wkt = f'SRID=4326;POINT({lon} {lat})'
            else:
                print(f"Warning: Order {order_id} has no location data.")

            # --- Insert data into the bronze table ---
            insert_query = """
                INSERT INTO bronze.raw_orders_geospatial (
                    customer_id, restaurant_id, order_status, order_details, delivery_location
                ) VALUES (%s, %s, %s, %s, ST_GeogFromText(%s));
            """
            try:
                cur.execute(insert_query, (
                    customer_id,
                    restaurant_id,
                    order_status,
                    order_details_json,
                    delivery_location_wkt
                ))
                db_conn.commit() # Commit the transaction
                print(f"Successfully inserted order {order_id} into bronze layer.")
            except Exception as e:
                print(f"Error inserting order {order_id}: {e}")
                db_conn.rollback() # Rollback the transaction on error
                # In a real production system, you might move this message to a dead-letter queue
                continue

    except KeyboardInterrupt:
        print("Consumer process interrupted by user.")
    except Exception as e:
        print(f"A critical error occurred in the consumer loop: {e}")
    finally:
        if db_conn:
            cur.close()
            db_conn.close()
            print("Database connection closed.")

if __name__ == "__main__":
    consume_and_write()
