-- Enable PostGIS extension
CREATE EXTENSION IF NOT EXISTS postgis;

-- Create a schema for the core application data
CREATE SCHEMA IF NOT EXISTS core;

-- Table for Restaurants
-- FIX: Renamed to plural 'restaurants' for consistency.
CREATE TABLE IF NOT EXISTS core.restaurants (
    id SERIAL PRIMARY KEY,
    restaurant_name VARCHAR(255) NOT NULL,
    street VARCHAR(255) NOT NULL,
    city VARCHAR(255) NOT NULL,
    country VARCHAR(255) NOT NULL,
    -- Delivery zone for the restaurant, using SRID 4326 for WGS 84
    delivery_boundary GEOGRAPHY(POLYGON, 4326)
    working_hours JSONB NOT NULL default '{}'::jsonb,
    peak_hours JSONB not null default '[]'::jsonb,
    base_min_interval_seconds INTEGER not null default 30,
    base_max_interval_seconds INTEGER NOT NULL DEFAULT 90
);

create table if not exists core.menu_items(
    id serial primary key, 
    restaurant_id int not null REFERENCES core.restaurants(id),
    dish_name VARCHAR(255) not null,
    description text,
    price NUMERIC(10,2) not null,
    image_url VARCHAR(255)
)
-- Table for Customers
CREATE TABLE IF NOT EXISTS core.customers (
    id SERIAL PRIMARY KEY,
    -- FIX: Removed extra comma before NOT NULL.
    name VARCHAR(255) NOT NULL,
    email VARCHAR(255) UNIQUE NOT NULL,
    -- Customer's default location
    location GEOGRAPHY(POINT, 4326)
);

-- Table for Drivers
CREATE TABLE IF NOT EXISTS core.drivers (
    id SERIAL PRIMARY KEY,
    name VARCHAR(255) NOT NULL,
    vehicle_id VARCHAR(50),
    restaurant_id INT NOT NULL REFERENCES core.restaurants(id),
    current_location GEOGRAPHY(POINT, 4326),
    -- New status model for advanced batching logic
    status VARCHAR(50) NOT NULL DEFAULT 'available' CHECK (status IN ('available', 'collecting', 'delivering')),
    current_order_count INT NOT NULL DEFAULT 0 CHECK (current_order_count >= 0 AND current_order_count <= 5),
    batch_window_ends_at TIMESTAMPTZ
);

alter table core.drivers add column status VARCHAR(50) NOT NULL DEFAULT 'available' CHECK (status IN ('available', 'collecting', 'delivering')),
alter table core.drivers add column current_order_count INT NOT NULL DEFAULT 0 CHECK (current_order_count >= 0 AND current_order_count <= 5),
    batch_window_ends_at TIMESTAMPTZ
-- Table for Orders
-- FIX: Renamed to 'core.orders' to be in the correct schema and for consistency.
CREATE TABLE IF NOT EXISTS bronze.raw_orders_geospatial (
    id SERIAL PRIMARY KEY,
    customer_id INT NOT NULL REFERENCES core.customers(id),
    -- FIX: Foreign key now correctly points to 'core.restaurants'.
    restaurant_id INT NOT NULL REFERENCES core.restaurants(id),
    driver_id INT REFERENCES core.drivers(id),
    order_status VARCHAR(50) NOT NULL DEFAULT 'pending',
    order_details JSONB,
    delivery_location GEOGRAPHY(POINT, 4326),
    processed BOOLEAN NOT NULL DEFAULT FALSE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

Drop table core.orders;

-- === Indexes for Geospatial Queries ===
-- These GIST indexes are crucial for fast location-based lookups.
-- FIX: Index now correctly points to the 'core.restaurants' table.
CREATE INDEX IF NOT EXISTS restaurants_geo_idx ON core.restaurants USING GIST (delivery_boundary);
CREATE INDEX IF NOT EXISTS customers_geo_idx ON core.customers USING GIST (location);
-- FIX: Index now correctly points to the existing 'current_location' column.
CREATE INDEX IF NOT EXISTS drivers_geo_idx ON core.drivers USING GIST (current_location);
-- FIX: Index now correctly points to the 'core.orders' table.
CREATE INDEX IF NOT EXISTS orders_geo_idx ON core.orders USING GIST (delivery_location);