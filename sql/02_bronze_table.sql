-- Membuat Tabel yellow_tripdata

DROP TABLE IF EXISTS bronze.raw_yellow_tripdata;

CREATE TABLE bronze.raw_yellow_tripdata (
    vendor_id INT,
    tpep_pickup_datetime TIMESTAMP,
    tpep_dropoff_datetime TIMESTAMP,
    passenger_count INT,
    trip_distance FLOAT,
    ratecode_id INT,
    store_and_fwd_flag TEXT,
    pu_location_id INT,
    do_location_id INT,
    payment_type INT,
    fare_amount FLOAT,
    extra FLOAT,
    mta_tax FLOAT,
    tip_amount FLOAT,
    tolls_amount FLOAT,
    improvement_surcharge FLOAT,
    total_amount FLOAT,
    congestion_surcharge FLOAT,
    airport_fee FLOAT,
    cbd_congestion_fee FLOAT
);

DROP TABLE IF EXISTS bronze.raw_taxi_zone;

CREATE TABLE bronze.raw_taxi_zone (
    location_id INT,
    borough TEXT,
    zone TEXT,
    service_zone TEXT
);