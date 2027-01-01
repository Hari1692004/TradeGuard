"""Shared access to the Docker services. Each test gets its own topics and database."""

import os
import uuid
from collections.abc import AsyncIterator, Iterator
from pathlib import Path

import psycopg
import pytest
from aiokafka.admin import AIOKafkaAdminClient, NewTopic

from tradeguard.storage.migrate import migrate

BOOTSTRAP = os.environ.get("KAFKA_TEST_BOOTSTRAP", "127.0.0.1:29092")
POSTGRES_HOST = os.environ.get("POSTGRES_TEST_HOST", "127.0.0.1")
ENV_FILE = Path(__file__).parents[1] / ".env"


def _postgres_password() -> str:
    if password := os.environ.get("POSTGRES_PASSWORD"):
        return password
    lines = ENV_FILE.read_text(encoding="utf-8").splitlines() if ENV_FILE.exists() else []
    settings = dict(line.split("=", 1) for line in lines if "=" in line and line[0] != "#")
    return settings["POSTGRES_PASSWORD"]


@pytest.fixture
def dsn() -> Iterator[str]:
    """A migrated, empty database that is dropped afterwards."""
    server = f"postgresql://tradeguard:{_postgres_password()}@{POSTGRES_HOST}:5432"
    name = f"test_{uuid.uuid4().hex}"
    with psycopg.connect(f"{server}/tradeguard", autocommit=True) as admin:
        admin.execute(f'CREATE DATABASE "{name}"')
        try:
            with psycopg.connect(f"{server}/{name}") as conn:
                migrate(conn)
            yield f"{server}/{name}"
        finally:
            admin.execute(f'DROP DATABASE "{name}" WITH (FORCE)')


@pytest.fixture
async def topics() -> AsyncIterator[tuple[str, str]]:
    """Temporary raw and dead-letter topics."""
    suffix = uuid.uuid4().hex
    raw, dlq = f"test.raw.{suffix}", f"test.dlq.{suffix}"
    admin = AIOKafkaAdminClient(bootstrap_servers=BOOTSTRAP)
    await admin.start()
    try:
        await admin.create_topics([NewTopic(raw, 6, 1), NewTopic(dlq, 1, 1)])
        yield raw, dlq
        await admin.delete_topics([raw, dlq])
    finally:
        await admin.close()
