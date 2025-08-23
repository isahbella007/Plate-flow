-- Parent table to hold unique, order-level information
CREATE TABLE IF NOT EXISTS silver.orders_parent (
    order_id VARCHAR(255) PRIMARY KEY, -- Using the natural key from the source data
    restaurant_id INT NOT NULL REFERENCES core.restaurants(id),
    customer_id INT NOT NULL REFERENCES core.customers(id),
    driver_id INT REFERENCES core.drivers(id), -- Assigned driver, can be NULL
    total_price NUMERIC(10, 2) NOT NULL,
    order_status VARCHAR(50) NOT NULL CHECK (order_status IN (
        'rejected_out_of_zone',
        'accepted_awaiting_driver',
        'assigned_for_collection',
        'out_for_delivery',
        'delivered'
    )),
    payment_method VARCHAR(50) NOT NULL,
    order_timestamp TIMESTAMPTZ NOT NULL,
    delivery_location GEOGRAPHY(POINT, 4326),
    priority_score FLOAT NOT NULL DEFAULT 0, -- For ranking orders in the queue
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Child table to hold the individual items within each order
CREATE TABLE IF NOT EXISTS silver.order_items (
    order_item_id SERIAL PRIMARY KEY,
    order_id VARCHAR(255) NOT NULL REFERENCES silver.orders_parent(order_id), -- References the parent table's PK
    dish_id INT NOT NULL REFERENCES core.menu_items(id),
    dish_name VARCHAR(255) NOT NULL,
    quantity INT NOT NULL,
    price NUMERIC(10, 2) NOT NULL, -- Price per item
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
