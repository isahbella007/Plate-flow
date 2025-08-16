-- This script populates the database with initial data for the GeoFlow V2 project.
-- It uses WKT (Well-Known Text) to define geospatial data and ST_GeogFromText to convert it to the GEOGRAPHY type.

-- === RESTAURANTS ===
-- Insert the two restaurants with their specified delivery boundaries from the CSV.
INSERT INTO core.restaurants (restaurant_name, street, city, country, delivery_boundary) VALUES
(
    'Lush Dishes',
    '20 adoko street',
    'Port Harcourt',
    'Nigeria',
    -- WKT Polygon for the delivery area, using SRID 4326
    ST_GeogFromText('SRID=4326;POLYGON ((6.9802435 4.8843468, 6.9809865 4.8831282, 6.9819118 4.883684, 6.9812735 4.8846969, 6.9802435 4.8843468))')
),
(
    'Celery Dishes',
    '456 Green Avenue',
    'Port Harcourt',
    'Nigeria',
    -- WKT Polygon for the delivery area, using SRID 4326
    ST_GeogFromText('SRID=4326;POLYGON ((6.9911773 4.8707744, 6.9945033 4.8681499, 6.996075 4.8702612, 6.9932373 4.8723511, 6.9911773 4.8707744))')
);

-- === CUSTOMERS ===
-- Insert four customers. Two are inside delivery zones, and two are outside.
INSERT INTO core.customers (name, email, location) VALUES
(
    'Alice (In Zone)',
    'alice@example.com',
    -- This point is INSIDE the Royal Chillies delivery boundary.
    ST_GeogFromText('SRID=4326;POINT(6.9810 4.8840)')
),
(
    'Bob (In Zone)',
    'bob@example.com',
    -- This point is INSIDE the Celery Dishes delivery boundary.
    ST_GeogFromText('SRID=4326;POINT(6.9930 4.8700)')
),
(
    'Charlie (Out of Zone)',
    'charlie@example.com',
    -- This point is OUTSIDE any delivery boundary.
    ST_GeogFromText('SRID=4326;POINT(6.975 4.890)')
),
(
    'Diana (Out of Zone)',
    'diana@example.com',
    -- This point is also OUTSIDE any delivery boundary.
    ST_GeogFromText('SRID=4326;POINT(7.000 4.865)')
);

-- === DRIVERS ===
-- Insert one driver for each restaurant.
-- We use a subquery to get the restaurant ID by name.
-- The driver's initial location is set to the restaurant's location.
INSERT INTO core.drivers (name, vehicle_id, restaurant_id, current_location, is_available) VALUES
(
    'David Driver',
    'PLATE-001',
    (SELECT id FROM core.restaurants WHERE restaurant_name = 'Lush Dishes'),
    -- This point corresponds to the location of 'Lush Dishes' from the CSV.
    ST_GeogFromText('SRID=4326;POINT(6.9810129 4.8833784)'),
    TRUE
),
(
    'Frank Fast',
    'PLATE-002',
    (SELECT id FROM core.restaurants WHERE restaurant_name = 'Celery Dishes'),
    -- This point corresponds to the location of 'Celery Dishes' from the CSV.
    ST_GeogFromText('SRID=4326;POINT(6.9938663 4.868761)'),
    TRUE
);