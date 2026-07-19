import os
from pathlib import Path

from sqlalchemy import create_engine


POSTGRES_HOST = os.getenv("POSTGRES_HOST", "localhost")
POSTGRES_PORT = os.getenv("POSTGRES_PORT", "5434")
POSTGRES_DB = os.getenv("POSTGRES_DB", "taxi_db_new")
POSTGRES_USER = os.getenv("POSTGRES_USER", "taxi_user")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "taxi_pass")

PROJECT_ROOT = Path(
    os.getenv("PROJECT_ROOT", ".")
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


def create_gold_views():
    sql_path = (
        PROJECT_ROOT
        /"sql"/"03_gold_mart.sql"
    )

    sql_script = sql_path.read_text(
        encoding="utf-8"
    )

    with engine.begin() as connection:
        connection.exec_driver_sql(
            sql_script
        )

    print("Gold views berhasil dibuat.")


if __name__ == "__main__":
    create_gold_views()