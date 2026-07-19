import csv
import os
from io import StringIO
from pathlib import Path

import pandas as pd
from sqlalchemy import create_engine,text


# =====================================================
# KONFIGURASI POSTGRESQL
# =====================================================

POSTGRES_HOST = os.getenv(
    "POSTGRES_HOST",
    "localhost",
)

POSTGRES_PORT = os.getenv(
    "POSTGRES_PORT",
    "5434",
)

POSTGRES_DB = os.getenv(
    "POSTGRES_DB",
    "taxi_db_new",
)

POSTGRES_USER = os.getenv(
    "POSTGRES_USER",
    "taxi_user",
)

POSTGRES_PASSWORD = os.getenv(
    "POSTGRES_PASSWORD",
    "taxi_pass",
)


DATABASE_URL = (
    f"postgresql+psycopg2://"
    f"{POSTGRES_USER}:{POSTGRES_PASSWORD}"
    f"@{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"
)


engine = create_engine(
    DATABASE_URL,
    pool_pre_ping=True,
)


# PATH PROJECT

PROJECT_ROOT = Path(os.getenv("PROJECT_ROOT",".",))

taxi_trip_file = (
    PROJECT_ROOT
    / "./data_lake/raw/raw_yellow_tripdata_2026-01.parquet"
)

taxi_zone_file = (
    PROJECT_ROOT
    / "./data_lake/raw/raw_taxi_zone_lookup.csv"
)

# Membuat list kolom yang bertipe data INTEGER
INTEGER_COLUMNS = {
    "vendor_id",
    "passenger_count",
    "ratecode_id",
    "pu_location_id",
    "do_location_id",
    "payment_type",
    "location_id"
}

# Membuat function COPY to PostgreSQL
def copy_to_postgres(table, conn, keys, data_iter):
    db_connection = conn.connection

    with db_connection.cursor() as cursor:
        csv_buffer = StringIO()

        csv_writer = csv.writer(
            csv_buffer,
            lineterminator="\n",
        )

        for row in data_iter:
            cleaned_row = []

            for column, value in zip(keys, row):
                if pd.isna(value):
                    cleaned_row.append(r"\N")
                elif column in INTEGER_COLUMNS:
                    cleaned_row.append(int(value))
                else:
                    cleaned_row.append(value)

            csv_writer.writerow(cleaned_row)

        csv_buffer.seek(0)

        column_names = ", ".join(
            f'"{column}"' for column in keys
        )

        table_name = (
            f'"{table.schema}"."{table.name}"'
        )

        copy_query = f"""
            COPY {table_name} ({column_names})
            FROM STDIN
            WITH (
                FORMAT CSV,
                NULL '\\N'
            )
        """

        cursor.copy_expert(
            copy_query,
            csv_buffer
        )

# Membuat Truncate Table agar tabel kosong sata data di muat ulang

def truncate_tables():
    with engine.begin() as conn:
        conn.execute(
            text(
                """
                TRUNCATE TABLE
                    bronze.raw_yellow_tripdata,
                    bronze.raw_taxi_zone;
                """
            )
        )
    print("Bronze Table Truncated...")

# Memuat data di file yellow_trip_data
def load_taxi_trips():
    taxi_trip_df = pd.read_parquet(taxi_trip_file)
    
    taxi_trip_df = taxi_trip_df.rename(
        columns={
            "VendorID": "vendor_id",
            "RatecodeID": "ratecode_id",
            "PULocationID": "pu_location_id",
            "DOLocationID": "do_location_id",
            "Airport_fee": "airport_fee"
        }
    )

    target_columns = [
        "vendor_id",
        "tpep_pickup_datetime",
        "tpep_dropoff_datetime",
        "passenger_count",
        "trip_distance",
        "ratecode_id",
        "store_and_fwd_flag",
        "pu_location_id",
        "do_location_id",
        "payment_type",
        "fare_amount",
        "extra",
        "mta_tax",
        "tip_amount",
        "tolls_amount",
        "improvement_surcharge",
        "total_amount",
        "congestion_surcharge",
        "airport_fee",
        "cbd_congestion_fee",
    ]

    taxi_trip_df = taxi_trip_df[target_columns]

    print("Starting Load raw_yellow_tripdata to PostgreSQL...")

    taxi_trip_df.to_sql(
        name="raw_yellow_tripdata",
        con=engine,
        schema="bronze",
        if_exists="append",
        index=False,
        method=copy_to_postgres,
        chunksize=100_000
    )

    print('Success Loaded raw_yellow_tripdata')
    print(f'{len(taxi_trip_df):,} rows')

# Memuat data Taxi Zone
def load_taxi_zone():
    taxi_zone_df = pd.read_csv(taxi_zone_file)
    taxi_zone_df = taxi_zone_df.rename(
        columns={
            "LocationID": "location_id",
            "Borough": "borough",
            "Zone": "zone",
            "service_zone": "service_zone"
        }
    )

    target_columns = [
        "location_id",
        "borough",
        "zone",
        "service_zone",
    ]

    taxi_zone_df = taxi_zone_df[target_columns]

    print("Starting Load raw_taxi_zone to PostgreSQL...")

    taxi_zone_df.to_sql(
        name="raw_taxi_zone",
        con=engine,
        schema="bronze",
        if_exists="append",
        index=False,
        method=copy_to_postgres,
        chunksize=100_000
    )

    print('Success Loaded raw_taxi_zone')
    print(f'{len(taxi_zone_df):,} rows')

# Untuk menjalankan proses load bronze
def run_bronze_pipeline():
    try:
        truncate_tables()
        load_taxi_trips()
        load_taxi_zone()

        print("Bronze Pipeline Success")

    except Exception as error:
        print("Bronze Pipeline Failed:", error,)
        raise

if __name__ == "__main__":
    run_bronze_pipeline()