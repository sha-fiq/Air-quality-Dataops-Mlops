"""Apply the idempotent project schema to an existing PostgreSQL database."""

import os
from pathlib import Path

import psycopg2


def main() -> None:
    database_url = os.getenv(
        "DATABASE_URL",
        "postgresql://airquality:airquality_pass@localhost:5432/airquality_db",
    )
    schema_path = Path(__file__).with_name("schema.sql")
    statements = [
        statement.strip()
        for statement in schema_path.read_text(encoding="utf-8").split(";")
        if statement.strip()
    ]

    with psycopg2.connect(database_url) as connection:
        with connection.cursor() as cursor:
            for statement in statements:
                cursor.execute(statement)

    print(f"Applied {len(statements)} idempotent schema statements.")


if __name__ == "__main__":
    main()
