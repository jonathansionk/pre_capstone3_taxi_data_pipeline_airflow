-- =====================================================
-- 1. Payment Summary
-- =====================================================

CREATE OR REPLACE VIEW gold.vw_payment_summary AS
SELECT
    payment_type,
    payment_type_name,
    COUNT(pickup_datetime) AS total_trips,
    SUM(passenger_count) AS total_passenger,
    SUM(total_amount) AS total_revenue,
    AVG(total_amount) AS average_revenue_per_trip,
    AVG(tip_amount) AS average_tip_per_trip

FROM silver.yellow_tripdata
GROUP BY
    payment_type,
    payment_type_name;

-- =====================================================
-- 2. Route Performance
-- =====================================================

CREATE OR REPLACE VIEW gold.vw_route_performance AS
SELECT
    pickup_location_id,
    pickup_borough,
    pickup_zone,
    dropoff_location_id,
    dropoff_borough,
    dropoff_zone,
    COUNT(pickup_datetime) AS total_trips,
    SUM(passenger_count) AS total_passengers,
    AVG(trip_duration_minutes) AS average_trip_duration_minutes,
    AVG(trip_distance) AS average_trip_distance,
    SUM(total_amount) AS total_revenue,
    AVG(total_amount) AS average_revenue_per_trip
FROM silver.yellow_tripdata
GROUP BY 
    pickup_location_id,
    pickup_borough,
    pickup_zone,
    dropoff_location_id,
    dropoff_borough,
    dropoff_zone;

-- =====================================================
-- 3. Daily Revenue
-- =====================================================

CREATE OR REPLACE VIEW gold.vw_daily_revenue AS
SELECT
    pickup_date,
    COUNT(pickup_datetime) AS total_trips,
    SUM(passenger_count) AS total_passengers,
    SUM(fare_amount) AS total_fare_amount,
    SUM(tip_amount) AS total_tip_amount,
    SUM(tolls_amount) AS total_tolls_amount,
    SUM(total_amount) AS total_revenue,
    AVG(total_amount) AS average_revenue_per_trip,
    AVG(trip_distance) AS average_trip_distance,
    AVG(trip_duration_minutes) AS average_trip_duration_minutes
FROM silver.yellow_tripdata
GROUP BY 
    pickup_date;





