import os

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType

# Konfigurasi PostgreSQL
DB_HOST = os.getenv("POSTGRES_HOST", "postgres")
DB_PORT = os.getenv("POSTGRES_PORT", "5432")
DB_NAME = os.getenv("POSTGRES_DB", "taxi_db_new")
DB_USER = os.getenv("POSTGRES_USER", "taxi_user")
DB_PASSWORD = os.getenv("POSTGRES_PASSWORD", "taxi_pass")

JDBC_URL = (
    f"jdbc:postgresql://"
    f"{DB_HOST}:{DB_PORT}/{DB_NAME}"
)

JDBC_PROPERTIES = {
    "user": DB_USER,
    "password": DB_PASSWORD,
    "driver": "org.postgresql.Driver"
}


# Membuat spark session
def create_spark_session():
    return(
        SparkSession.builder
        .appName("TaxiPySparkTransformation")
        # .master("local[*]")
        # .config(
        #     "spark.jars.packages",
        #     "org.postgresql:postgresql:42.7.7"
        # )

        .config(
            "spark.sql.session.timeZone",
            "Asia/Jakarta"
        )
        .getOrCreate()
    )

# Membuat function untuk membaca tabel di postgre menggunakan JDBC
def read_postgres_table(spark: SparkSession,table_name: str):
    return(
        spark.read
        .format("jdbc")
        .option("url",JDBC_URL)
        .option("dbtable",table_name)
        .option("user",DB_USER)
        .option("password",DB_PASSWORD)
        .option("driver", "org.postgresql.Driver")
        .option("fetchsize", "10000")
        .load()
    )

# Function untuk menulis DataFrame spark ke postgre sql
def write_postgres_table(dataframe, table_name:str):
    (
        dataframe.write
        .format("jdbc")
        .option("url",JDBC_URL)
        .option("dbtable",table_name)
        .option("user",DB_USER)
        .option("password",DB_PASSWORD)
        .option("driver", "org.postgresql.Driver")
        .mode("overwrite")
        .save()
    )

# Membuat nama kolom standar
def standardize_col_name(trip_df: DataFrame):
    return(
        trip_df
        .withColumnRenamed("tpep_pickup_datetime", "pickup_datetime")
        .withColumnRenamed("tpep_dropoff_datetime", "dropoff_datetime")
    )



# Membersihkan data null,
def clean_trip_data(trip_df: DataFrame):
    return(
        trip_df
        .filter(F.col("pickup_datetime").isNotNull()) #membersihkan nilai null di kolom pickup_datetime
        .filter(F.col("dropoff_datetime").isNotNull()) #membersihkan nilai null di kolom dropoff_datetime
        .filter(F.col("dropoff_datetime") > F.col("pickup_datetime"))#memfilter durasi yang valid
        .filter(F.col("trip_distance") >= 0) #memfilter data jarak yang valid
        .filter(F.col("fare_amount") >= 0) #memfilter data fare_amount yang valid
        .filter(F.col("total_amount") >= 0) #memfilter total amount yang valid
        .dropDuplicates() #mengahpus data yang duplikat 
    )

# Membuat kolom turunan
def add_col_features(trip_df:DataFrame):
    return(
        trip_df
        .withColumn("pickup_date",F.to_date("pickup_datetime")) #Menambhkan Tgl Pickup
        .withColumn("pickup_hour", F.hour("pickup_datetime")) #Menambahkan Jam Pickup
        .withColumn("pickup_day_name", F.date_format("pickup_datetime","EEEE")) #Menambahkan Day name

        # Membuat kolom is weekend
        .withColumn(
            "is_weekend",
            F.when(
                F.dayofweek("pickup_datetime")
                .isin(1,7), True
            ).otherwise(False)
        )
        
        # Membuat kategori waktu
        .withColumn(
            "time_period",
            F.when(
                F.col("pickup_hour").between(7,9),
                "Morning Rush"    
            )
            .when(
                F.col("pickup_hour").between(0,5),
                "Late Night"
            )
            .when(
                F.col("pickup_hour").between(6,10),
                "Morning"
            )
            .when(
                F.col("pickup_hour").between(11,15),
                "Afternoon"
            )
            .when(
                F.col("pickup_hour").between(16,19),
                "Evening Rush"
            )
            .when(
                F.col("pickup_hour").between(20,23),
                "Night"
            )
            
            .otherwise("Unknown")

        )

        # Membuat Trip Durasi Minutes
        .withColumn(
            "trip_duration_minutes",
            (F.unix_timestamp("dropoff_datetime")- F.unix_timestamp("pickup_datetime"))/F.lit(60.0)
        )

        .filter(F.col("trip_duration_minutes") >= 0) #Memastikan durasi Valid             
    )

# Membuat function untuk memapping payment dan store forward
def add_mapping(trip_df:DataFrame):
    return(
        trip_df
        # Membuat Mapping payment type
        .withColumn(
            "payment_type_name",
            F.when(
                F.col("payment_type") == 1,
                "Credit Card"
            )
            .when(
                F.col("payment_type") == 2,
                "Cash"
            )
            .when(
                F.col("payment_type") == 3,
                "No Charge"
            )
            .when(
                F.col("payment_type") == 4,
                "Dispute"
            )
            .when(
                F.col("payment_type") == 0,
                "Unknown"
            )
            .otherwise("Other")
        )

        # Mapping store and forward flag
        .withColumn(
            "store_and_fwd_category",
            F.when(
                F.col("store_and_fwd_flag") == "Y",
                "Store and Forward"
            )
            .when(
                F.col("store_and_fwd_flag") == "N",
                "Normal"
            )
            .otherwise("Unknown")
        )
    )

# Membersihkan dan standarisasi taxi zone
def standardize_zone_data(zone_df: DataFrame):
    return (
        zone_df
        .withColumn(
            "location_id",
            F.col("location_id").cast(IntegerType()),
        )
        .withColumn(
            "borough",
            F.trim(F.col("borough")),
        )
        .withColumn(
            "zone",
            F.trim(F.col("zone")),
        )
        .withColumn(
            "service_zone",
            F.trim(F.col("service_zone")),
        )
        .filter(
            F.col("location_id").isNotNull()
        )
        .dropDuplicates(
            ["location_id"]
        )
    )

# Melakukan mapping zona lokasi

def add_location_mapping(trip_df:DataFrame, zone_df:DataFrame):

    pickup_zone_df = zone_df.select(
        F.col("location_id").alias(
            "pickup_location_id"
        ),
        F.col("borough").alias(
            "pickup_borough"
        ),
        F.col("zone").alias(
            "pickup_zone"
        ),
        F.col("service_zone").alias(
            "pickup_service_zone"
        )
    )

    dropoff_zone_df = zone_df.select(
         F.col("location_id").alias(
            "dropoff_location_id"
        ),
        F.col("borough").alias(
            "dropoff_borough"
        ),
        F.col("zone").alias(
            "dropoff_zone"
        ),
        F.col("service_zone").alias(
            "dropoff_service_zone"
        )
    )

    transformed_df = (
        trip_df

        # Rename lokasi id 
        .withColumnRenamed("pu_location_id","pickup_location_id")
        .withColumnRenamed("do_location_id","dropoff_location_id")

        # Melakukan Join lokasi pickup
        .join(
            pickup_zone_df,
            on="pickup_location_id",
            how="left"
        )

        # join lokasi dropoff
        .join(
            dropoff_zone_df,
            on="dropoff_location_id",
            how="left"
        )

    )

    return transformed_df


# Memilih kolom akhir di silver

def select_silver_column(trip_df: DataFrame):
    return trip_df.select(
        "vendor_id",
        "pickup_datetime",
        "dropoff_datetime",

      
        "pickup_date",
        "pickup_hour",
        "pickup_day_name",
        "is_weekend",
        "time_period",
        "trip_duration_minutes",

        "passenger_count",
        "trip_distance",
        "ratecode_id",
        "store_and_fwd_flag",
        "store_and_fwd_category",

        "pickup_location_id",
        "pickup_borough",
        "pickup_zone",
        "pickup_service_zone",

        "dropoff_location_id",
        "dropoff_borough",
        "dropoff_zone",
        "dropoff_service_zone",

        "payment_type",
        "payment_type_name",

        "fare_amount",
        "extra",
        "mta_tax",
        "tip_amount",
        "tolls_amount",
        "improvement_surcharge",
        "total_amount",
        "congestion_surcharge",
        "airport_fee",
        "cbd_congestion_fee"       
    )

# Menjalankan seluruh function
def run_silver_transformation():

    spark = create_spark_session()

    try:
        print("Reading Bronze Data From PostgreSql...")

        bronze_trip_df = read_postgres_table(spark,"bronze.raw_yellow_tripdata")
        bronze_zone_df = read_postgres_table(spark,"bronze.raw_taxi_zone")
        standardize_trip_df = (standardize_col_name(bronze_trip_df))
        clean_trip_df = (clean_trip_data(standardize_trip_df))
        enriched_trip_df = (add_col_features(clean_trip_df))
        categorical_trip_df = (add_mapping(enriched_trip_df))
        cleaned_zone_df = (standardize_zone_data(bronze_zone_df))
        mapped_trip_df = add_location_mapping(categorical_trip_df,cleaned_zone_df)
        silver_trip_df = select_silver_column(mapped_trip_df)

        # print(f'Silver Data Taxi Trip Rows : {silver_trip_df.count():,}')
        print("Writing Silver tables to PostgreSQL...")

        write_postgres_table(silver_trip_df,"silver.yellow_tripdata")
        write_postgres_table(cleaned_zone_df,"silver.taxi_zone")

        print("Silver transformation completed successfully")

    except Exception as error:
        print("Silver Transformation failed: ", error)
        raise
    finally:
        spark.stop()

if __name__ == "__main__":
    run_silver_transformation()


