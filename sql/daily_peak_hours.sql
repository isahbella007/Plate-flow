    -- sql/daily_peak_hours.sql
WITH hourly_orders AS (
    SELECT
        DATE(order_timestamp) AS report_date,
        restaurant_id,
        EXTRACT(HOUR FROM order_timestamp) AS peak_hour,
        COUNT(DISTINCT order_id) AS orders_in_peak_hour
    FROM silver.orders
    WHERE DATE(order_timestamp) = %s
    GROUP BY DATE(order_timestamp), restaurant_id, EXTRACT(HOUR FROM order_timestamp)
)
INSERT INTO gold.daily_peak_hours (
    report_date,
    restaurant_id,
    peak_hour,
    orders_in_peak_hour
)
SELECT
    report_date,
    restaurant_id,
    peak_hour,
    orders_in_peak_hour
FROM hourly_orders
ON CONFLICT (report_date, restaurant_id, peak_hour) DO UPDATE SET
    orders_in_peak_hour = EXCLUDED.orders_in_peak_hour;