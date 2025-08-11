

import json
import time
import psycopg2
from psycopg2 import extras


DB_HOST = 'postgres' # Use 'postgres' as the hostname since consumer will run inside Docker network
DB_NAME = 'airflow'
DB_USER = 'airflow'
DB_PASSWORD = 'airflow'
DB_PORT = '5432'

def create_db_connection(): 
    # establishes the connection to the database 
    print("Establish connection to the database in the silver processing")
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
            print("Connection established")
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
    

def fetch_unprocessed_orders(conn): # Now takes 'conn' as an argument
    """
    Fetches orders from bronze.raw_orders that have not yet been processed.
    """
    unprocessed_orders = []
    cursor = None # Initialize cursor to None for finally block
    try:
        if not conn:
            print("No database connection available to fetch orders.")
            return [] # Return empty list if no connection

        print("Fetching unprocessed orders from bronze.raw_orders...")
        cursor = conn.cursor()
        
        query = """
        SELECT
            id, order_id, customer_id, restaurant_id, order_timestamp,
            total_price, items, payment_method, delivery_address, order_status
        FROM bronze.raw_orders
        WHERE processed = FALSE;
        """
        cursor.execute(query)
        unprocessed_orders = cursor.fetchall() # This reads the result

        print(f"Found {len(unprocessed_orders)} unprocessed orders.")
        return unprocessed_orders

    except psycopg2.Error as e: # Only catching psycopg2 errors here
        print(f"Something went wrong while reading the raw orders: {e}")
        # No need for conn.rollback() here as we are only reading
        return [] # Return empty list on error
    finally:
        if cursor: # Check if cursor was successfully created before closing
            cursor.close()
            print("Cursor closed")

def process_bronze_to_silver(unprocessed_orders, conn): 
    silver_records = []
    processed_bronze_ids = []

    cursor = None
    try: 
        if not conn: 
            print("No database connection available for processing")
            return

        cursor = conn.cursor()

        if not unprocessed_orders: 
            print("No new orders to process in the Bronze layer")
            return 
        
        for row_tuple in unprocessed_orders: 
            bronze_id = row_tuple[0]
            processed_bronze_ids.append(bronze_id)

            # convert the jsonb back to python dicts/list
            raw_items = json.loads(row_tuple[6]) if isinstance(row_tuple[6], str) else row_tuple[6]
            raw_delivery_address = json.loads(row_tuple[8]) if isinstance(row_tuple[8], str) else row_tuple[8]

            # flatten the items 
            for item in raw_items: 
                silver_record = (
                    row_tuple[1], #order id
                    row_tuple[2], #customer id
                    row_tuple[3], #restaurant id
                    row_tuple[4], #order timestamp
                    row_tuple[5], #total_price
                    item.get('name'), 
                    item.get('price'), 
                    item.get('quantity'), 
                    row_tuple[7], 
                    raw_delivery_address.get('street'), 
                    raw_delivery_address.get('city'), 
                    raw_delivery_address.get('zip_code'), 
                    raw_delivery_address.get('country'), 
                    row_tuple[9]
                )
                silver_records.append(silver_record)

        # bulk insert 
        if silver_records: 
            print(f"Preparing to insert {len(silver_records)} records into silver.orders...")
            insert_query = """
                INSERT INTO silver.orders (
                    order_id, customer_id, restaurant_id, order_timestamp,
                    total_price, item_name, item_price, item_quantity, payment_method,
                    delivery_address_street, delivery_address_city, delivery_address_zip_code,
                    delivery_address_country, order_status
                ) VALUES %s;
                """
            # we would use execute values for efficient bulk insert 
            extras.execute_values(cursor, insert_query, silver_records)
            conn.commit()
            print(f"Successfully inserted {len(silver_records)} records into silver.orders")
        
        # the next thing is to update the bronze.raw_orders to processed 
        if processed_bronze_ids: 
            print(f"Marking {len(processed_bronze_ids)} orders as processed in bronze.raw orders")
            update_query = """ UPDATE bronze.raw_orders SET processed = TRUE where id IN %s"""

            cursor.execute(update_query, (tuple(processed_bronze_ids),))
            conn.commit()
            print("Successfully updated processed flages in the bronze.raw_orders")
    
    except Exception as e: 
        print(f"An error occured during Silver layer processing: {e}")
        if conn:
            conn.rollback()
            print("Transaction rolled back due to error")
    finally: 
        if cursor:
            cursor.close()
            print("Cursor closed for process.")

def main():
    conn = None 
    try: 
        conn = create_db_connection()
        if conn: 
            result = fetch_unprocessed_orders(conn)
            process_bronze_to_silver(result, conn)
        else: 
            print("Main: Could not establish database connection")
    except Exception as e: 
        print(f"Error in the main processing loop: {e}")
    finally: 
        if conn: 
            conn.close()
            print("PostgreSQL connection closed ")

if __name__ == "__main__": 
    main()