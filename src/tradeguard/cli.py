"""Command line entry point. Commands are added by the PRs that implement them."""

import argparse
import asyncio
import logging
import signal
import sys
from collections.abc import Sequence
from importlib.metadata import version

from tradeguard.config import ConfigError, Settings
from tradeguard.producer.service import run
from tradeguard.storage.migrate import migrate
from tradeguard.storage.postgres import connect


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="tradeguard")
    parser.add_argument("--version", action="version", version=version("tradeguard"))
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("produce", help="capture live trades into Kafka")
    commands.add_parser("migrate", help="create or update the PostgreSQL tables")
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    # httpx logs every request at INFO, which drowns our own messages during a repair.
    logging.getLogger("httpx").setLevel(logging.WARNING)
    try:
        settings = Settings.from_env()
    except ConfigError as error:
        print(f"tradeguard: {error}", file=sys.stderr)
        return 2
    if args.command == "migrate":
        _migrate(settings)
    else:
        asyncio.run(_produce(settings))
    return 0


def _migrate(settings: Settings) -> None:
    with connect(settings.postgres_dsn) as conn:
        applied = migrate(conn)
    print(f"applied: {', '.join(applied) or 'nothing new'}")


async def _produce(settings: Settings) -> None:
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    # Docker stops a container with SIGTERM, and Ctrl+C sends SIGINT.
    for signum in (signal.SIGINT, signal.SIGTERM):
        signal.signal(signum, lambda *_: loop.call_soon_threadsafe(stop.set))
    await run(settings, stop)
