"""Opening PostgreSQL connections."""

import psycopg


def connect(dsn: str) -> psycopg.Connection:
    """Connect with limits, so an unreachable server cannot hang the caller for long."""
    return psycopg.connect(
        dsn,
        connect_timeout=5,
        options="-c statement_timeout=10000 -c timezone=UTC",
        tcp_user_timeout=10_000,
        application_name="tradeguard",
    )
