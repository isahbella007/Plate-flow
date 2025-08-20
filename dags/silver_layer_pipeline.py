from airflow import DAG
from airflow.decorators import task
from datetime import datetime, timedelta
from v2.config.db_connection import create_db_connection
from psycopg2.extras import RealDictCursor

with DAG(
    dag_id="silver_layer_pipeline",
    start_date=datetime(2025, 8, 20),
    schedule=timedelta(minutes=1),
    catchup=False,
    tags=["geo-flow"],
    default_args={
        "owner": "airflow",
        "depends_on_past": False,
        "email_on_failure": False,
        "email_on_retry": False,
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
    },
) as dag:
    # we define the task. I think we would have to call a script that calls fetches unprocessed data from the bronze, transform and put in silver
    @task
    def process_and_validate_orders():
        print("Starting processing and validating")
        db_conn = create_db_connection()
        try:
            cur = db_conn.cursor(cursor_factory=RealDictCursor)

            # A single, more efficient query to get all orders and check their geofence status
            validation_query = """
                SELECT
                    o.id,
                    o.restaurant_id,
                    ST_Contains(r.delivery_boundary::geometry, o.delivery_location::geometry) AS is_inside
                FROM bronze.raw_orders_geospatial AS o
                JOIN core.restaurants AS r ON o.restaurant_id = r.id
                WHERE o.processed = FALSE;
            """
            cur.execute(validation_query)
            validated_orders = cur.fetchall()

            if not validated_orders:
                print("No unprocessed orders")

            for order in validated_orders:
                order_id = order['id']
                restaurant_id = order['restaurant_id']
                is_inside = order['is_inside']

                if is_inside:
                    print(f"Order with id {order_id} delivery location is within restaurant_id {restaurant_id}")
                else:
                    print(f"Order with id {order_id} must be rejected. It is out of bounds for restaurant_id {restaurant_id}")
        except Exception as e:
            print(f"Fatal error occurred while processing and validating unprocessed raw orders: {e}")
        finally:
            if db_conn:
                cur.close()
                db_conn.close()
                print("Database connection closed")

    process_and_validate_orders()
