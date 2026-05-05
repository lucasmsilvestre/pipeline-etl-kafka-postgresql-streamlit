import os
from pathlib import Path

import psycopg2


def get_connection():
    dsn = os.environ["POSTGRES_DSN"]
    return psycopg2.connect(dsn)


def run_migrations(conn):
    migrations_dir = Path(__file__).parent.parent.parent / "db" / "migrations"
    sql_files = sorted(migrations_dir.glob("*.sql"))
    with conn.cursor() as cur:
        for sql_file in sql_files:
            cur.execute(sql_file.read_text())
    conn.commit()
