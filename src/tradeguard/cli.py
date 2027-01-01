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


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="tradeguard")
    parser.add_argument("--version", action="version", version=version("tradeguard"))
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("produce", help="capture live trades into Kafka")
    parser.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    try:
        settings = Settings.from_env()
    except ConfigError as error:
        print(f"tradeguard: {error}", file=sys.stderr)
        return 2
    asyncio.run(_produce(settings))
    return 0


async def _produce(settings: Settings) -> None:
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    # Docker stops a container with SIGTERM, and Ctrl+C sends SIGINT.
    for signum in (signal.SIGINT, signal.SIGTERM):
        signal.signal(signum, lambda *_: loop.call_soon_threadsafe(stop.set))
    await run(settings, stop)
