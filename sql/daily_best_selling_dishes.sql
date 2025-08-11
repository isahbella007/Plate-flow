-- we would make use of the window functions because we
-- need to perform calculations across a set of table rows that are related to the current row
-- unlike aggregate function that group rows into a single output row

-- should contain the top 5 items for each restaurant for the current day!

-- sql/daily_best_selling_dishes.sql
WITH daily_item_sales AS (
    SELECT
        Date(order_timestamp) AS report_date,
        restaurant_id,
        item_name,
        SUM(item_quantity) AS total_quantity_sold,
        SUM(item_price * item_quantity) AS total_item_revenue -- calculate revenue per item
    FROM silver.orders
    WHERE DATE(order_timestamp) = %s
    GROUP By DATE(order_timestamp), restaurant_id, item_name
),
ranked_daily_item_sales AS(
    SELECT
        report_date,
        restaurant_id,
        item_name,
        total_quantity_sold,
        total_item_revenue,
        -- REMOVED THE COMMA BEFORE ORDER BY
        RANK() OVER (PARTITION BY report_date, restaurant_id ORDER BY total_quantity_sold DESC, total_item_revenue DESC, item_name ASC) as item_rank
    FROM daily_item_sales
)
-- now we want to insert naturally
INSERT INTO gold.daily_best_selling_dishes(
    report_date,
    restaurant_id,
    item_name,
    total_quantity_sold,
    total_item_revenue,
    item_rank
)
-- the select and on conflict is here because if there is an error/conflic
SELECT
    report_date,
    restaurant_id,
    item_name,
    total_quantity_sold,
    total_item_revenue,
    item_rank
FROM ranked_daily_item_sales
WHERE item_rank <=5
ON CONFLICT(report_date, restaurant_id, item_name) DO update set
    total_quantity_sold = EXCLUDED.total_quantity_sold,
    total_item_revenue = EXCLUDED.total_item_revenue,
    item_rank = EXCLUDED.item_rank;