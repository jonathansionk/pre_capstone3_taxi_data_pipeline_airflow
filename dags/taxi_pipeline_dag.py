from __future__ import annotations

import os
import subprocess
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.docker.operators.docker import DockerOperator
from docker.types import Mount


# =====================================================
# KONFIGURASI PROJECT
# =====================================================

PROJECT_ROOT = Path(
    os.getenv(
        "PROJECT_ROOT",
        "/opt/airflow/project",
    )
)

SCRIPTS_PATH = PROJECT_ROOT / "scripts"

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


# =====================================================
# FUNCTION UNTUK MENJALANKAN SCRIPT PYTHON
# =====================================================

def run_python_script(script_name: str) -> None:
    script_path = SCRIPTS_PATH / script_name

    if not script_path.exists():
        raise FileNotFoundError(
            f"Script tidak ditemukan: {script_path}"
        )

    print(f"Menjalankan script: {script_path}")

    subprocess.run(
        [
            "python",
            str(script_path),
        ],
        cwd=str(PROJECT_ROOT),
        check=True,
    )


# =====================================================
# PYTHON CALLABLE SETIAP TASK
# =====================================================

def run_initialize_database() -> None:
    run_python_script("initialize_database.py")


def run_extract() -> None:
    run_python_script("extract.py")


def run_bronze() -> None:
    run_python_script("load_to_postgres.py")


def run_gold() -> None:
    run_python_script("gold_view.py")


# =====================================================
# DEFAULT ARGUMENTS
# =====================================================

default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}


# =====================================================
# DAG
# =====================================================

with DAG(
    dag_id="taxi_data_pipeline",
    description=(
        "End-to-end taxi data pipeline "
        "from initialization, extract, bronze, silver, to gold"
    ),
    default_args=default_args,

    # DAG tidak memakai jadwal cron.
    # DAG akan ditrigger oleh service airflow-trigger
    # ketika Docker Compose dijalankan.
    schedule=None,

    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,

    tags=[
        "taxi",
        "postgresql",
        "pyspark",
        "bronze",
        "silver",
        "gold",
    ],
) as dag:

    # =================================================
    # TASK 1: INISIALISASI DATABASE
    # =================================================

    initialize_task = PythonOperator(
        task_id="initialize_postgresql_schema",
        python_callable=run_initialize_database,
    )


    # =================================================
    # TASK 2: EXTRACT KE DATA LAKE
    # =================================================

    extract_task = PythonOperator(
        task_id="extract_to_data_lake",
        python_callable=run_extract,
    )


    # =================================================
    # TASK 3: LOAD KE BRONZE
    # =================================================

    bronze_task = PythonOperator(
        task_id="load_to_postgres_bronze",
        python_callable=run_bronze,
    )


    # =================================================
    # TASK 4: TRANSFORM KE SILVER DENGAN SPARK
    # =================================================

    silver_task = DockerOperator(
        task_id="transform_to_silver",

        image="taxi-spark:latest",

        docker_url="unix://var/run/docker.sock",
        api_version="auto",

        # Harus sama dengan nama network pada docker-compose.yml
        network_mode="taxi_network",

        # Agar DockerOperator tidak membuat temporary mount
        mount_tmp_dir=False,

        # Container Spark dihapus otomatis jika berhasil
        auto_remove="success",

        user="0:0",
        mem_limit="4g",

        environment={
            "POSTGRES_HOST": "postgres",
            "POSTGRES_PORT": "5432",
            "POSTGRES_DB": POSTGRES_DB,
            "POSTGRES_USER": POSTGRES_USER,
            "POSTGRES_PASSWORD": POSTGRES_PASSWORD,
            "HOME": "/opt/spark/work-dir",
        },

        mounts=[
            Mount(
                source="taxi_spark_ivy_cache",
                target="/opt/spark/work-dir/.ivy2",
                type="volume",
            )
        ],

        command=[
            "/opt/spark/bin/spark-submit",
            "--master",
            "local[2]",
            "--driver-memory",
            "3g",
            "--conf",
            "spark.driver.maxResultSize=1g",
            "--conf",
            "spark.sql.shuffle.partitions=8",
            "--conf",
            "spark.default.parallelism=8",
            "--conf",
            "spark.jars.ivy=/opt/spark/work-dir/.ivy2",
            "--packages",
            "org.postgresql:postgresql:42.7.7",
            "/app/scripts/spark_transform.py",
        ],
    )


    # =================================================
    # TASK 5: BUILD GOLD VIEW
    # =================================================

    gold_task = PythonOperator(
        task_id="build_gold_views",
        python_callable=run_gold,
    )


    # =================================================
    # DEPENDENCY TASK
    # =================================================

    (
        initialize_task
        >> extract_task
        >> bronze_task
        >> silver_task
        >> gold_task
    )