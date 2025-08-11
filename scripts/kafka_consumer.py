from base64 import decode
import json
import time
from kafka.consumer import KafkaConsumer
import psycopg2

# Kafka configuration
KAFKA_BROKER = 'broker:29092' # Use 'broker' as the hostname since consumer will run inside Docker network or needs to resolve 'broker'
KAFKA_TOPIC = 'raw_orders'
KAFKA_GROUP_ID = 'bronze_layer_consumer_group' # Consumer group to ensure messages are processed once

# PostgreSQL configuration
DB_HOST = 'postgres' # Use 'postgres' as the hostname since consumer will run inside Docker network
DB_NAME = 'airflow'
DB_USER = 'airflow'
DB_PASSWORD = 'airflow'
DB_PORT = '5432'

def create_db_connection(): 
    # establishes a connection to the database 
    print("Attempting to connect to PostgreSQL...")
    retries = 5
    while retries > 0: 
        try: 
            conn = psycopg2.connect(
                host=DB_HOST,
                database=DB_NAME,
                user=DB_USER,
                password=DB_PASSWORD,
                port=DB_PORT
            )
            print('Connection established')
            return conn
        except psycopg2.OperationalError as e: 
            print(f"Error connecting to database: {e}")
            retries -= 1
            if retries > 0: 
                print(f"Retrying in 5 seconds... {retries} attempts left")
                time.sleep(5)
            else: 
                raise Exception("Failed to connect to PostgreSQL after multiple attempts")
        return None

def consume_messages(): 
    print('You are running the consume messages at least')
    # Consumes messages from Kafka and inserts them into Postgresql
    consumer = None 
    conn = None 
    try: 
        print("Initializing Kafka Consumer...")
        # Initalize Kafka Consumer 
        consumer = KafkaConsumer(
            KAFKA_TOPIC,
            bootstrap_servers=[KAFKA_BROKER],
            group_id=KAFKA_GROUP_ID,
            auto_offset_reset='earliest', # Start reading at the earliest message if no offset is committed
            enable_auto_commit=True,
            auto_commit_interval_ms=1000, # Commit offsets every 1 second
            value_deserializer=lambda x: json.loads(x.decode('utf-8'))
        )
        print(f"Starting kafka consumer for topic: {KAFKA_TOPIC} in group: {KAFKA_GROUP_ID}")

        # establish db connection 
        conn = create_db_connection()
        if not conn: 
            print("Could not establish database connection. Exiting.")
            return
        
        cursor = conn.cursor()
        print("Starting to consume messages...")

        for message in consumer: 
            order_data = message.value

            try: 
                # we prepare the data for insertion 
                print(f"the order data is {order_data}")

                # Prepare data for insertion
                order_id = order_data.get('order_id')
                customer_id = order_data.get('customer_id')
                restaurant_id = order_data.get('restaurant_id')
                order_timestamp_str = order_data.get('order_timestamp')
                total_price = order_data.get('total_price')
                items = json.dumps(order_data.get('items')) # Store as JSON string for JSONB column
                payment_method = order_data.get('payment_method')
                delivery_address = json.dumps(order_data.get('delivery_address')) # Store as JSON string for JSONB column
                order_status = order_data.get('order_status')

                # Convert ISO format string to datetime object if necessary, or ensure it's compatible
                # psycopg2 can often handle ISO format strings directly for TIMESTAMP WITH TIME ZONE
                # order_timestamp = datetime.fromisoformat(order_timestamp_str) if order_timestamp_str else None

                insert_query = """
                INSERT INTO bronze.raw_orders (
                    order_id, customer_id, restaurant_id, order_timestamp,
                    total_price, items, payment_method, delivery_address, order_status
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s);
                """
                cursor.execute(insert_query, (
                    order_id, customer_id, restaurant_id, order_timestamp_str,
                    total_price, items, payment_method, delivery_address, order_status
                ))
                conn.commit()
                print(f"Inserted order {order_id} into bronze.raw_orders.")
            except (json.JSONDecodeError, KeyError, psycopg2.Error) as e:
                print(f"Error processing message or inserting into DB: {e}")
                conn.rollback()
                print(f"Problematic message value: {order_data}")
    
    except KeyboardInterrupt: 
        print("Consumer stopped.")
    except Exception as e: 
        print(f"An unexpected error occured: {e}")
    finally:
        if consumer: 
            consumer.close()
            print("Kafka consumer closed")
        if conn: 
            conn.close()
            print("PostgreSqL connection closed")

if __name__ == "__main__":
    consume_messages()