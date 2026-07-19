# Pre Capstone Project 3 — Local Taxi Data Pipeline

## 1. Deskripsi Project

Project ini merupakan pre capstopne 3 Data Engineer Purwadikha. Untuk mengolah dataset Taxi menggunakan Python, Apache Airflow, PySpark, PostgreSQL, Docker, Docker Compose, SQL, dan Local Data Lake.

Pipeline dibangun untuk menjalankan alur berikut:

```text
Extract Dataset Taxi
        ↓
Load to PostgreSQL Bronze Layer
        ↓
Transform Bronze data with PySpark
        ↓
Load to PostgreSQL Silver Layer
        ↓
Make View to PostgreSQL Gold Layer
        ↓
Orchestrated by Apache Airflow
```
---

## 2. Cara Menjalankan Keseluruhan Project

1. Buka Visual Studio Code, lalu buka terminal di Visual Studio Code nya

2. Clone Repository
    
    ```bash
    git clone https://github.com/jonathansionk/pre_capstone3_taxi_data_pipeline_airflow
    cd pre_capstone3_taxi_data_pipeline_airflow

3. Pastikan Docker Aktif
    Buka Docker Desktop
    Pastikan status Running

4. Jalankan Pipeline

    Pastikan terminal berada di folder project yang terdapat file docker-compose.yml.
    Kemudian jalankan:
    ```bash
    docker compose up -d

5. Pipeline Berjalan Otomatis

    Pipeline akan berjalan dengan urutan:

    Database Initialization → Extract Raw Data → Load Bronze → Transform Silver → Mart Gold

6. Cara Melihat Airflow :

Buka browser dan akses:

```text
http://localhost:8081
```

Login menggunakan akun berikut:

```text
Username: admin
Password: admin
```

Setelah berhasil masuk:

1. Cari DAG bernama `taxi_data_pipeline`.
2. Klik nama DAG tersebut.
3. Buka menu **Grid**.
4. Periksa status seluruh task.

Task yang tersedia:

```text
initialize_postgresql_schema
extract_to_data_lake
load_to_postgres_bronze
transform_to_silver
build_gold_views
```

Pipeline dinyatakan berhasil apabila:

- seluruh task berwarna hijau;
- DAG Run berstatus `Success`;
- tidak terdapat task berwarna merah;
- `Total success` menunjukkan run yang berhasil.

Alur pipeline

Buka menu **Graph** untuk melihat dependency task:

```text
initialize_postgresql_schema
        ↓
extract_to_data_lake
        ↓
load_to_postgres_bronze
        ↓
transform_to_silver
        ↓
build_gold_views
```
---

## 3. Struktur Folder

```text
03.PROJECT PRE CAPSTONE 3/
│
├── dags/
│   ├── __pycache__/
│   └── taxi_pipeline_dag.py
│
├── data_lake/
│   └── raw/
│       ├── raw_taxi_zone_lookup.csv
│       └── raw_yellow_tripdata_2026-01.parquet
│
├── logs/
│
├── plugins/
│
├── scripts/
│   ├── __pycache__/
│   ├── extract.py
│   ├── gold_view.py
│   ├── initialize_database.py
│   ├── load_to_postgres.py
│   └── spark_transform.py
│
├── sql/
│   ├── 01_schema.sql
│   ├── 02_bronze_table.sql
│   └── 03_gold_mart.sql
│
├── .env
├── docker-compose.yml
├── Dockerfile.airflow
├── Dockerfile.spark
├── README.md
└── requirements.txt
```

## 4. Penjelasan folder dan file

#### `dags/taxi_pipeline_dag.py`

Berisi DAG Apache Airflow yang mengatur urutan dan dependency seluruh task pipeline.

#### `data_lake/raw`

Menyimpan file mentah hasil extract:

```text
raw_yellow_tripdata_2026-01.parquet
raw_taxi_zone_lookup.csv
```

#### `logs`

Menyimpan log yang dihasilkan oleh Apache Airflow.

#### `scripts/extract.py`

Mengunduh dataset NYC Taxi dan menyimpannya ke local data lake.

#### `scripts/initialize_database.py`

Menjalankan file SQL untuk membuat schema dan tabel awal PostgreSQL.

File SQL yang digunakan:

```text
sql/01_schema.sql
sql/02_bronze_table.sql
```

#### `scripts/load_to_postgres.py`

Membaca file mentah dari local data lake dan memasukkannya ke PostgreSQL Bronze Layer.

#### `scripts/spark_transform.py`

Membaca tabel Bronze melalui JDBC, melakukan proses transformasi menggunakan Apache Spark, kemudian menyimpan hasilnya ke Silver Layer.

#### `scripts/gold_view.py`

Menjalankan file SQL Gold Mart untuk membuat view analitik pada Gold Layer.

#### `sql/01_schema.sql`

Membuat schema PostgreSQL:

```text
bronze
silver
gold
```

#### `sql/02_bronze_table.sql`

Membuat tabel pada Bronze Layer:

```text
bronze.raw_yellow_tripdata
bronze.raw_taxi_zone
```

#### `sql/03_gold_mart.sql`

Membuat view pada Gold Layer:

```text
gold.vw_daily_revenue
gold.vw_payment_summary
gold.vw_route_performance
```

#### `.env`

Menyimpan konfigurasi database dan akun Airflow.

#### `docker-compose.yml`

Menjalankan seluruh service PostgreSQL, Airflow, Docker network, dan konfigurasi Spark.

#### `Dockerfile.airflow`

Membuat custom image Airflow beserta dependency Python yang dibutuhkan.

#### `Dockerfile.spark`

Membuat image Apache Spark untuk menjalankan transformasi Bronze menuju Silver.

#### `requirements.txt`

Menyimpan dependency Python yang dibutuhkan oleh custom image Airflow.

---

## 5. Penjelasan Desain Tabel

Database PostgreSQL dibagi menjadi tiga layer:

```text
Bronze Layer
      ↓
Silver Layer
      ↓
Gold Layer
```

### 1. `bronze.raw_yellow_tripdata`

Tabel ini menyimpan seluruh data mentah perjalanan NYC Taxi yang berasal dari file Parquet. Data pada tabel ini masih mengikuti struktur dataset sumber dan belum melalui proses cleansing atau transformasi bisnis. Tabel ini menjadi sumber utama untuk proses transformasi menggunakan Apache Spark.

---

### 2. `bronze.raw_taxi_zone`

Tabel ini menyimpan data mentah referensi lokasi dan zona taksi yang berasal dari file CSV. Data ini digunakan untuk menerjemahkan ID lokasi pickup dan dropoff menjadi informasi wilayah yang lebih mudah dipahami.

---

### 3. `silver.yellow_tripdata`

Tabel ini menyimpan data perjalanan taksi yang sudah dibersihkan, divalidasi, dan diperkaya menggunakan Apache Spark. Tabel ini menjadi sumber utama untuk pembuatan Gold Layer.

---

### 4. `silver.taxi_zone`

Tabel ini menyimpan data referensi zona yang sudah disesuaikan untuk digunakan pada Silver Layer. Tabel ini digunakan oleh Spark untuk melakukan enrichment pada data perjalanan. Dengan tabel ini, ID lokasi dapat diterjemahkan menjadi borough, zone, dan service zone.

---

### 5. `gold.vw_daily_revenue`

View ini menyajikan ringkasan perjalanan dan pendapatan berdasarkan tanggal pickup.View ini dapat digunakan untuk melihat tren jumlah perjalanan harian, tren pendapatan harian, tanggal dengan pendapatan tertinggi.
---

### 6. `gold.vw_payment_summary`

View ini menyajikan ringkasan perjalanan berdasarkan metode pembayaran. View ini dapat digunakan untuk mengetahui metode pembayaran yang paling sering digunakan ,metode pembayaran dengan total revenue tertinggi, perbandingan tip berdasarkan metode pembayaran.

---

### 7. `gold.vw_route_performance`

View ini menyajikan performa perjalanan berdasarkan kombinasi pickup zone dan dropoff zone. View ini dapat digunakan untuk mengetahui rute dengan jumlah perjalanan tertinggi, rute dengan total revenue tertinggi,rata-rata jarak pada setiap rute, rata-rata durasi perjalanan pada setiap rute.