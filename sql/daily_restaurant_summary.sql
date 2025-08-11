-- our aim is to write a query that will gather the unique orders total and then we insert into the daily_restaurant_summary table or we update to avoid idepotency 

WITH unique_order_totals AS (
    SELECT DISTINCT 
        order_id, 
        restaurant_id, 
        order_timestamp, 
        total_price AS order_total_price
    FROM silver.orders
    WHERE DATE(order_timestamp) = %s
)
insert into gold.daily_restaurant_summary(
    report_date, 
    restaurant_id, 
    total_orders, 
    total_revenue, 
    average_order_value
)
SELECT
    DATE(uot.order_timestamp) AS report_date, 
    uot.restaurant_id, 
    COUNT(DISTINCT uot.order_id) AS total_orders,
    SUM(uot.order_total_price) AS total_revenue,
    CASE
        WHEN COUNT(DISTINCT uot.order_id) > 0 THEN SUM(uot.order_total_price) / COUNT(DISTINCT uot.order_id)
        ELSE 0.0
    END AS average_order_value
from unique_order_totals as uot
GROUP by 
    date(uot.order_timestamp), 
    uot.restaurant_id
ON CONFLICT(report_date, restaurant_id) DO UPDATE SET 
    total_orders = EXCLUDED.total_orders, 
    total_revenue = EXCLUDED.total_revenue, 
    average_order_value = EXCLUDED.average_order_value