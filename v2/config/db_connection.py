import os
import psycopg2
import time


DB_HOST = os.environ.get('DB_HOST', 'postgres')
DB_NAME = os.environ.get('DB_NAME', 'postgres')
DB_USER = os.environ.get('DB_USER', 'airflow')
DB_PASSWORD = os.environ.get('DB_PASSWORD', 'airflow')

def create_db_connection():
    """Creates and returns a connection to the PostgreSQL database."""
    print("Connecting to the database ")
    while True:
        try:
            conn = psycopg2.connect(
                host=DB_HOST,
                database=DB_NAME,
                user=DB_USER,
                password=DB_PASSWORD
            )
            print("PostgreSQL connection established successfully.")
            return conn
        except psycopg2.OperationalError as e:
            print(f"Could not connect to PostgreSQL at {DB_HOST}. Retrying in 5 seconds... Error: {e}")
            time.sleep(5)