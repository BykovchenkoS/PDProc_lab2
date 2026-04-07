CREATE TABLE IF NOT EXISTS zone_revenue (
    pickup_location_id INT PRIMARY KEY,
    total_fare DOUBLE PRECISION,
    avg_passengers DOUBLE PRECISION,
    processing_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);