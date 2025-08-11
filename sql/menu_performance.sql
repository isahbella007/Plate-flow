    -- sql/daily_menu_performance.sql
    WITH daily_item_performance AS (
        SELECT
            DATE(order_timestamp) AS report_date,
            restaurant_id,
            item_name,
            SUM(item_quantity) AS total_quantity_sold,
            SUM(item_price * item_quantity) AS total_item_revenue
        FROM silver.orders
        WHERE DATE(order_timestamp) = %s
        GROUP BY DATE(order_timestamp), restaurant_id, item_name
    )
    INSERT INTO gold.daily_menu_performance (
        report_date,
        restaurant_id,
        item_name,
        total_quantity_sold,
        total_item_revenue
    )
    SELECT
        report_date,
        restaurant_id,
        item_name,
        total_quantity_sold,
        total_item_revenue
    FROM daily_item_performance
    ON CONFLICT (report_date, restaurant_id, item_name) DO UPDATE SET
        total_quantity_sold = EXCLUDED.total_quantity_sold,
        total_item_revenue = EXCLUDED.total_item_revenue;