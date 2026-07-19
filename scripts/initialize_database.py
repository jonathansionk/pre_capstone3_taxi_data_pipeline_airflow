import os
from pathlib import Path

from sqlalchemy import create_engine


PROJECT_ROOT = Path(
    os.getenv(
        "PROJECT_ROOT",
        "/opt/airflow/project",
    )
)

DATABASE_URL = (
    "postgresql+psycopg2://"
    f"{os.getenv('POSTGRES_USER', 'taxi_user')}:"
    f"{os.getenv('POSTGRES_PASSWORD', 'taxi_pass')}@"
    f"{os.getenv('POSTGRES_HOST', 'postgres')}:"
    f"{os.getenv('POSTGRES_PORT', '5432')}/"
    f"{os.getenv('POSTGRES_DB', 'taxi_db_new')}"
)

engine = create_engine(
    DATABASE_URL,
    pool_pre_ping=True,
)


def initialize_database() -> None:
    sql_files = [
        PROJECT_ROOT / "sql" / "01_schema.sql",
        PROJECT_ROOT / "sql" / "02_bronze_table.sql",
    ]

    print(f"PROJECT_ROOT: {PROJECT_ROOT}")
    print(f"DATABASE_URL host: {os.getenv('POSTGRES_HOST', 'postgres')}")
    print(f"Folder SQL: {PROJECT_ROOT / 'sql'}")

    for sql_file in sql_files:
        print(f"Mengecek file: {sql_file}")

        if not sql_file.exists():
            raise FileNotFoundError(
                f"File SQL tidak ditemukan: {sql_file}"
            )

    with engine.begin() as connection:
        for sql_file in sql_files:
            sql_script = sql_file.read_text(
                encoding="utf-8"
            )

            connection.exec_driver_sql(
                sql_script
            )

            print(
                f"SQL berhasil dijalankan: {sql_file.name}"
            )


if __name__ == "__main__":
    initialize_database()