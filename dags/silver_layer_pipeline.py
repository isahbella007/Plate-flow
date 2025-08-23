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
        print("Starting processing and validating raw orders...")
        db_conn = create_db_connection()
        if not db_conn:
            print("Failed to get DB connection. Aborting.")
            return

        try:
            cur = db_conn.cursor(cursor_factory=RealDictCursor)

            # Step 1: Fetch all unprocessed orders and their geofence status
            validation_query = """
                SELECT
                    o.id,   
                    o.restaurant_id,
                    o.customer_id,
                    o.delivery_location,
                    o.order_details, 
                    ST_Contains(r.delivery_boundary::geometry, o.delivery_location::geometry) AS is_inside
                FROM bronze.raw_orders_geospatial AS o
                JOIN core.restaurants AS r ON o.restaurant_id = r.id
                WHERE o.processed = FALSE;
            """
            cur.execute(validation_query)
            unprocessed_orders = cur.fetchall()

            if not unprocessed_orders:
                print("No unprocessed orders found.")
                return

            print(f"Found {len(unprocessed_orders)} unprocessed orders to validate.")

            # Step 2: Process each order and insert into the Silver layer
            for order in unprocessed_orders:
                bronze_order_id = order["id"]
                order_details = order["order_details"]
                # The order_id in the silver tables is the string UUID from the JSON
                order_id_str = order_details["order_id"]

                try:
                    # Determine the status based on whether it's inside the delivery zone
                    status = (
                        "accepted_awaiting_driver"
                        if order["is_inside"]
                        else "rejected_out_of_zone"
                    )
                    print(f"Processing order {order_id_str} with status: {status}")

                    # Insert into the parent table
                    parent_insert_query = """
                        INSERT INTO silver.orders_parent (
                            order_id, restaurant_id, customer_id, total_price, order_status,
                            payment_method, order_timestamp, delivery_location
                        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s);
                    """
                    cur.execute(
                        parent_insert_query,
                        (
                            order_id_str,
                            order["restaurant_id"],
                            order["customer_id"],
                            order_details["total_price"],
                            status,
                            order_details["payment_method"],
                            order_details["order_timestamp"],
                            order["delivery_location"],
                        ),
                    )

                    # Insert into the items table
                    items_insert_query = """
                        INSERT INTO silver.order_items (
                            order_id, dish_id, dish_name, quantity, price
                        ) VALUES (%s, %s, %s, %s, %s);
                    """
                    for item in order_details["items"]:
                        cur.execute(
                            items_insert_query,
                            (
                                order_id_str,
                                item["dish_id"],
                                item["name"],
                                item["quantity"],
                                item["price"],
                            ),
                        )

                    # Mark the bronze record as processed to avoid reprocessing
                    update_bronze_query = "UPDATE bronze.raw_orders_geospatial SET processed = TRUE WHERE id = %s;"
                    cur.execute(update_bronze_query, (bronze_order_id,))

                    # Commit the transaction for this entire order
                    db_conn.commit()
                    print(f"Successfully processed and committed order {order_id_str}.")

                except Exception as e:
                    print(
                        f"Error processing order {order_id_str}. Rolling back transaction. Error: {e}"
                    )
                    db_conn.rollback()

            # Step 3: After processing all new orders, try to assign drivers to waiting orders
            print(
                "All new orders have been processed. Now attempting to assign drivers."
            )
            try_to_assign_orders(db_conn)

        except Exception as e:
            print(f"A fatal error occurred in the pipeline: {e}")
        finally:
            if db_conn:
                cur.close()
                db_conn.close()
                print("Database connection closed.")

    def try_to_assign_orders(db_conn):
        """
        This function attempts to assign available drivers to orders that are
        in the 'accepted_awaiting_driver' queue.

        This is the placeholder for our next development step.
        """
        try:
            cur = db_conn.cursor(cursor_factory=RealDictCursor)
            # we want to get the orders from the silver.order_parent and determine the priority score as a first step
            prioritized_orders_query = """
                select order_id, restaurant_id, total_price, order_timestamp, ( (total_price / 1000) + (EXTRACT(EPOCH FROM (NOW() - order_timestamp)) / 300) ) AS
                priority_score
                from silver.orders_parent
                where order_status = 'accepted_awaiting_driver'
                order by priority_score DESC
            """
            cur.execute(prioritized_orders_query)
            waiting_orders = cur.fetchall()

            if not waiting_orders: 
                print("No orders are currently waiting for a driver")
                return 
            print(f"Found {len(waiting_orders)}")
            print(f"Highest pioritiy order is {waiting_orders[0]} with priority {waiting_orders[0]['priority_score']:.2f}")

            restaurants_with_backlog = {order['restaurant_id'] for order in waiting_orders}
            # fetch drivers with status collecting who have less than 5 orders and are within their 6 minutes timestamp 
            collecting_drivers_query = """
                select id, name, restaurant_id, status, current_order_count
                from core.drivers where status = 'collecting' AND current_order_count < 5 AND restaurant_id IN %s AND NOW() - batch_window_ends_at'
            """
            cur.execute(collecting_drivers_query, (tuple(restaurants_with_backlog),))
            drivers_collecting_orders = cur.fetchall()

            print(f"Found drivers collecting orders {len(drivers_collecting_orders)} at {drivers_collecting_orders['restaurant_id']}")

            # fetch all the available drivers for the restaurants 
            available_drivers_query = """
                select id, restaurant_id, status 
                from core.drivers where status = 'available'
                and restaurant_id IN %s
            """
            cur.execute(available_drivers_query, (tuple(restaurants_with_backlog),))
            available_drivers = cur.fetchall()
            print(f"Avaialable drivers to start new batches{len(available_drivers)}")

            # collecting the available driver by restaurant 
            available_drivers_by_res = {}
            for driver in available_drivers: 
                if driver['restaurant_id'] not in available_drivers_by_res:
                    available_drivers_by_res[driver['restaurant_id']] = []
                available_drivers_by_res[driver['restaurant_id']].append(driver)

            # collecting drivers collecting orders 
            collecting_drivers_by_res = {}
            for driver in drivers_collecting_orders:
                if driver['restaurant_id'] not in drivers_collecting_orders: 
                    collecting_drivers_by_res[driver['restaurant_id']] = []
                collecting_drivers_by_res[driver['restaurant_id']].append(driver)

            # for each of the high priority waiting orders, we will check if there is a driver in the restaurant who is collecting orders. if there is nobody, we check if there is an available driver and assign the order to the driver
            sql_updates_to_execute = []

            # loop through the prioritized list of waiting orders 
            for order in waiting_orders: 
                order_id = order['order_id']
                res_id = order['restaurant_id']

                # find a suitable collectig driver 
                if res_id in collecting_drivers_by_res and collecting_drivers_by_res[res_id]:
                    # sort drivers by who is closest to a full batch 
                    collecting_drivers_by_res[res_id].sort(key=lambda d: d['current_order_count'], reverse=True)

                    driver_to_assign = collecting_drivers_by_res[res_id][0]
                    print(f"Match (collecting): Assigning order {order_id} to driver {driver_to_assign['id']}")

                    # Prepare the SQL updates
                    sql_updates_to_execute.append({
                        "sql": "UPDATE silver.orders_parent SET order_status ='assigned_for_collection', driver_id = %s WHERE order_id = %s;",
                        "params": (driver_to_assign['id'], order_id)
                    })
                    sql_updates_to_execute.append({
                        "sql": "UPDATE core.drivers SET current_order_count = current_order_count + 1 WHERE id = %s;",
                        "params": (driver_to_assign['id'],)
                    })

                    # update the local python driver object to the state is current for the run: 
                    driver_to_assign['current_order_count'] += 1

                    # if driver batch is full, remove them from considerations
                    if driver_to_assign['current_order_count'] >= 5: 
                        collecting_drivers_by_res[res_id].pop(0)

                    continue

                if res_id in available_drivers_by_res and available_drivers_by_res[res_id]: 
                    
                    # we want to pick the first available driver from the list for now TODO:: make use of geographical proximity
                    driver_to_assign = available_drivers_by_res[res_id].pop(0)

                    print(f"MATCH (Available): Assigning order {order_id} to driver {driver_to_assign['id']} to start a new batch")

                     # Prepare the SQL updates
                    sql_updates_to_execute.append({
                        "sql": "UPDATE silver.orders_parent SET order_status ='assigned_for_collection', driver_id = %s WHERE order_id = %s;",
                        "params": (driver_to_assign['id'], order_id)
                    })
                    sql_updates_to_execute.append({
                        "sql": "UPDATE core.drivers SET status = 'collecting', current_order_count = 1,batch_window_ends_at = NOW() + INTERVAL '6 minutes' WHERE id = %s;",
                        "params": (driver_to_assign['id'],)
                    })

                    # move the driver from available to collecting list in the local state
                    driver_to_assign['current_order_count'] = 1
                    if res_id not in collecting_drivers_by_res:
                        collecting_drivers_by_res[res_id] = []
                    collecting_drivers_by_res[res_id].append(driver_to_assign)
                    continue

            # after the loop, execute all the updates in a single transaction 
            if sql_updates_to_execute: 
                print(f"Executing {len(sql_updates_to_execute)} database updates for order assignment....")
                try: 
                    for update in sql_updates_to_execute: 
                        cur.execute(update['sql'], update['params'])
                    db_conn.commit()
                except Exception as e: 
                    print(f"Error during final assignment commit. Rolling back: {e}")
                    db_conn.rollback()
        except Exception as e:
            print(f"An error occurred in the try to assign to orders: {e}")
        finally:
            if db_conn:
                cur.close()
                db_conn.close()

    process_and_validate_orders()
