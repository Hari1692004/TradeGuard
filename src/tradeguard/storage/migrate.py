"""Applies the SQL files in migrations/ once each, in name order."""

import logging
from importlib.resources import files

import psycopg

log = logging.getLogger(__name__)

# Any fixed number works. It stops two processes from migrating at the same time.
LOCK_ID = 7_420_011


def migrate(conn: psycopg.Connection) -> list[str]:
    """Apply every new migration in one transaction and return their names."""
    with conn.transaction():
        conn.execute("SELECT pg_advisory_xact_lock(%s)", (LOCK_ID,))
        conn.execute(
            "CREATE TABLE IF NOT EXISTS schema_migrations ("
            " name text PRIMARY KEY,"
            " applied_at timestamptz NOT NULL DEFAULT now())"
        )
        done = {name for (name,) in conn.execute("SELECT name FROM schema_migrations")}
        new = [(name, sql) for name, sql in _migrations() if name not in done]
        for name, sql in new:
            conn.execute(sql)
            conn.execute("INSERT INTO schema_migrations (name) VALUES (%s)", (name,))
            log.info("applied migration %s", name)
    return [name for name, _ in new]


def _migrations() -> list[tuple[str, bytes]]:
    folder = files("tradeguard.storage") / "migrations"
    return sorted((f.name, f.read_bytes()) for f in folder.iterdir() if f.name.endswith(".sql"))
