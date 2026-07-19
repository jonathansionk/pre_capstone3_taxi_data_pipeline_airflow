import requests
import os

from pathlib import Path

PROJECT_ROOT = Path(
    os.getenv("PROJECT_ROOT", ".")
)

RAW_PATH = PROJECT_ROOT / "data_lake" / "raw"
RAW_PATH.mkdir(parents=True, exist_ok=True)

yellow_trip_path = (
    RAW_PATH
    / "raw_yellow_tripdata_2026-01.parquet"
)

taxi_zone_path = (
    RAW_PATH
    / "raw_taxi_zone_lookup.csv"
)

# Link URL untuk mendownload data mentah 
yellow_trip_url = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2026-01.parquet"
taxi_zone_url = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"


# Function untuk ekstrak data

def extract_file(url, save_path):
    with requests.get(url, stream=True) as r:
        r.raise_for_status()
        with open(save_path, 'wb') as f:
            for chunk in r.iter_content(chunk_size=8192):
                f.write(chunk)

    
        print(f'Download Succes, file saved to : {save_path}')

# Function untuk menjalankan ekstrak data
def run_extract():
    extract_file(yellow_trip_url,yellow_trip_path)
    extract_file(taxi_zone_url,taxi_zone_path)


if __name__ == "__main__":
    run_extract()