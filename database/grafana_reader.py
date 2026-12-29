"""Create or update Grafana's read-only PostgreSQL account."""

import os
from contextlib import closing

import psycopg2
from psycopg2 import sql

ROLE_NAME = "grafana_reader"


def provision_grafana_reader(
    connection: psycopg2.extensions.connection,
    password: str,
) -> None:
    """Grant Grafana read-only access to current and future public tables."""
    if not password:
        raise ValueError("GRAFANA_READER_PASSWORD must not be empty")

    with connection.cursor() as cursor:
        cursor.execute("SELECT current_database(), current_user")
        identity = cursor.fetchone()
        if identity is None:
            raise RuntimeError("Could not determine the database and migration owner")
        database_name, owner_name = identity

        cursor.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (ROLE_NAME,))
        role_exists = cursor.fetchone() is not None
        action = "ALTER" if role_exists else "CREATE"
        cursor.execute(
            sql.SQL("{} ROLE {} WITH LOGIN PASSWORD {}").format(
                sql.SQL(action),
                sql.Identifier(ROLE_NAME),
                sql.Literal(password),
            )
        )
        cursor.execute(
            sql.SQL("GRANT CONNECT ON DATABASE {} TO {}").format(
                sql.Identifier(database_name),
                sql.Identifier(ROLE_NAME),
            )
        )
        cursor.execute(
            sql.SQL("GRANT USAGE ON SCHEMA public TO {}").format(
                sql.Identifier(ROLE_NAME),
            )
        )
        cursor.execute(
            sql.SQL("GRANT SELECT ON ALL TABLES IN SCHEMA public TO {}").format(
                sql.Identifier(ROLE_NAME),
            )
        )
        cursor.execute(
            sql.SQL(
                "ALTER DEFAULT PRIVILEGES FOR ROLE {} IN SCHEMA public "
                "GRANT SELECT ON TABLES TO {}"
            ).format(
                sql.Identifier(owner_name),
                sql.Identifier(ROLE_NAME),
            )
        )


def main() -> None:
    database_url = os.getenv("DATABASE_URL")
    password = os.getenv("GRAFANA_READER_PASSWORD")
    if not database_url:
        raise RuntimeError("DATABASE_URL is required to provision Grafana access")
    if not password:
        raise RuntimeError("GRAFANA_READER_PASSWORD is required to provision Grafana access")

    with closing(psycopg2.connect(database_url)) as connection:
        with connection:
            provision_grafana_reader(connection, password)

    print("Grafana's read-only PostgreSQL account is ready.")


if __name__ == "__main__":
    main()
