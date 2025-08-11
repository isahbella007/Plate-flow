import time
import psycopg2
import json # In case we need it, but likely not for Gold layer SQL
from datetime import datetime

# PostgreSQL configuration (copy from silver_layer_processor.py)
DB_HOST = 'postgres'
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

def load_sql_query(filepath): 
    # loads sql query from a specified file path
    try: 
        # ffff
        with open(filepath, 'r') as file:
            print(f"{filepath} opened successefully")
            return file.read()
    except FileNotFoundError: 
        print(f"Error: SQL file not found at {filepath}")
        return None
    except Exception as e: 
        print(f"Error loading SQL uery from {filepath}: {e}")
        return None


def process_silver_to_gold(): 
    conn = None 
    try: 
        conn  = create_db_connection()
        if not conn: 
            print("Could not establish database connection. Existing Gold processor")
            return
    
        # ----------KPI aggregations will go here ---------
        cursor = conn.cursor()
        # for now let us process for today's date. Airflow will handle dynamically later 
        process_date = datetime.now().date()

        print(f"Processing data for date: {process_date} into gold.daily_restaurant_summary..")
        # get the daily restauent summary 
        daily_summary_sql = load_sql_query('sql/daily_restaurant_summary.sql')
        if not daily_summary_sql: 
            print("Skipping daily restaurant summary due to SQL loading error")
            return 
        cursor.execute(daily_summary_sql, (process_date,))
        conn.commit()
        print(f"Successfully processed daily restaurant summaries for {process_date}")

        # --- Daily Best-Selling Dishes ---
        print(f"  Aggregating daily best-selling dishes for {process_date}...")
        best_selling_dishes_sql = load_sql_query('sql/daily_best_selling_dishes.sql')
        if not best_selling_dishes_sql:
            print("Skipping daily best-selling dishes due to SQL loading error.")
            return
        
        cursor.execute(best_selling_dishes_sql, (process_date,))
        conn.commit()
        print(f"  Successfully processed daily best-selling dishes for {process_date}.")

        # --- Daily Peak Hours ---
        print(f"  Aggregating daily peak hours for {process_date}...")
        daily_peak_hours_sql = load_sql_query('sql/daily_peak_hours.sql')
        if not daily_peak_hours_sql:
            print("Skipping daily peak hours due to SQL loading error.")
            return
        
        cursor.execute(daily_peak_hours_sql, (process_date,))
        conn.commit()
        print(f"  Successfully processed daily peak hours for {process_date}.")

        # --- Daily Menu Performance ---
        print(f"  Aggregating daily menu performance for {process_date}...")
        daily_menu_performance_sql = load_sql_query('sql/menu_performance.sql')
        if not daily_menu_performance_sql:
            print("Skipping daily menu performance due to SQL loading error.")
            return
        
        cursor.execute(daily_menu_performance_sql, (process_date,))
        conn.commit()
        print(f"  Successfully processed daily menu performance for {process_date}.")
        # Other KPI aggregation will be here
        
    except Exception as e: 
        print(f"An error occureed during Gold layer processing: {e}")
        if conn: 
            conn.rollback()
            print("Transaction rolled back due to error")
    finally: 
        if conn: 
            conn.close()
            print("PostgreSQL connection closed for Gold processor")

if __name__ == "__main__":
    process_silver_to_gold()