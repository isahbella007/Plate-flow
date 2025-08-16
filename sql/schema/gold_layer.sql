CREATE SCHEMA IF NOT EXISTS gold;
CREATE TABLE IF NOT EXISTS gold.daily_restaurant_summary (
    id SERIAL PRIMARY KEY,
    report_date DATE NOT NULL,
    restaurant_id VARCHAR(255) NOT NULL,
    total_orders INT NOT NULL,
    total_revenue NUMERIC(10, 2) NOT NULL,
    average_order_value NUMERIC(10, 2),
    UNIQUE(report_date, restaurant_id) -- Ensure one entry per restaurant per day
);

CREATE TABLE IF NOT EXISTS gold.daily_best_selling_dishes (
    id SERIAL PRIMARY KEY,
    report_date DATE NOT NULL,
    restaurant_id VARCHAR(255) NOT NULL,
    item_name VARCHAR(255) NOT NULL,
    total_quantity_sold INT NOT NULL,
    total_item_revenue NUMERIC(10, 2) NOT NULL,
    item_rank INT NOT NULL, -- Rank of the item for that restaurant on that day
    UNIQUE(report_date, restaurant_id, item_name)
);

CREATE TABLE IF NOT EXISTS gold.daily_peak_hours (
    id SERIAL PRIMARY KEY,
    report_date DATE NOT NULL,
    restaurant_id VARCHAR(255) NOT NULL,
    peak_hour INT NOT NULL, -- Hour of the day (0-23)
    orders_in_peak_hour INT NOT NULL,
    -- We can add top_item_in_peak_hour VARCHAR(255) later if we want to get granular
    UNIQUE(report_date, restaurant_id, peak_hour)
);

CREATE TABLE IF NOT EXISTS gold.daily_menu_performance (
    id SERIAL PRIMARY KEY,
    report_date DATE NOT NULL,
    restaurant_id VARCHAR(255) NOT NULL,
    item_name VARCHAR(255) NOT NULL,
    total_quantity_sold INT NOT NULL,
    total_item_revenue NUMERIC(10, 2) NOT NULL,
    UNIQUE(report_date, restaurant_id, item_name) -- Ensure one entry per item per restaurant per day
);