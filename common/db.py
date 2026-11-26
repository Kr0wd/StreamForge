from pathlib import Path

import psycopg

from common.config import Settings

SCHEMA = Path(__file__).resolve().parent.parent / "sql" / "001_schema.sql"


def connect(s: Settings | None = None, **kw) -> psycopg.Connection:
    return psycopg.connect((s or Settings()).pg_dsn, **kw)


def apply_schema(conn: psycopg.Connection) -> None:
    conn.execute(SCHEMA.read_text(encoding="utf-8"))
    conn.commit()
