"""Command line entry point. Commands are added by the PRs that implement them.

Each command imports what it needs when it runs, because the producer image has no Spark.
"""

import argparse
import asyncio
import logging
import signal
import sys
from collections.abc import Callable, Sequence
from importlib.metadata import version

from tradeguard.config import ConfigError, Settings


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="tradeguard")
    parser.add_argument("--version", action="version", version=version("tradeguard"))
    commands = parser.add_subparsers(dest="command", required=True)
    for name, (_, description) in COMMANDS.items():
        commands.add_parser(name, help=description)
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    # These log every request at INFO, which drowns our own messages.
    for noisy in ("httpx", "py4j"):
        logging.getLogger(noisy).setLevel(logging.WARNING)
    try:
        settings = Settings.from_env()
    except ConfigError as error:
        print(f"tradeguard: {error}", file=sys.stderr)
        return 2
    command, _ = COMMANDS[args.command]
    return command(settings)


def _migrate(settings: Settings) -> int:
    from tradeguard.storage.migrate import migrate
    from tradeguard.storage.postgres import connect

    with connect(settings.postgres_dsn) as conn:
        applied = migrate(conn)
    print(f"applied: {', '.join(applied) or 'nothing new'}")
    return 0


def _produce(settings: Settings) -> int:
    from tradeguard.producer.service import run

    async def until_signalled() -> None:
        stop = asyncio.Event()
        loop = asyncio.get_running_loop()
        _on_stop_signal(lambda: loop.call_soon_threadsafe(stop.set))
        await run(settings, stop)

    asyncio.run(until_signalled())
    return 0


def _stream(settings: Settings) -> int:
    from threading import Event

    from tradeguard.streaming.job import start_query, wait_until_stopped
    from tradeguard.streaming.session import build_session

    stop = Event()
    _on_stop_signal(stop.set)
    spark = build_session("tradeguard-stream")
    try:
        wait_until_stopped(start_query(spark, settings), stop.is_set)
    finally:
        spark.stop()
    return 0


def _check(settings: Settings) -> int:
    from tradeguard.streaming.ledger import count_problems, ledger_path
    from tradeguard.streaming.session import build_session

    # Small enough to run beside the streaming job.
    spark = build_session("tradeguard-check", cores=2, driver_memory="700m")
    try:
        ledger = spark.read.format("delta").load(ledger_path(settings.data_dir))
        symbols = count_problems(ledger)
    finally:
        spark.stop()
    if not symbols:
        print("the ledger is empty")
    for s in symbols:
        print(f"{s.symbol}: {s.rows} rows, {s.duplicates} duplicates, {s.missing} missing")
    return 1 if any(s.duplicates or s.missing for s in symbols) else 0


def _on_stop_signal(callback: Callable[[], object]) -> None:
    # Docker stops a container with SIGTERM, and Ctrl+C sends SIGINT.
    for signum in (signal.SIGINT, signal.SIGTERM):
        signal.signal(signum, lambda *_: callback())


COMMANDS: dict[str, tuple[Callable[[Settings], int], str]] = {
    "migrate": (_migrate, "create or update the PostgreSQL tables"),
    "produce": (_produce, "capture live trades into Kafka"),
    "stream": (_stream, "write trades from Kafka to the ledger"),
    "check": (_check, "count missing and duplicate trades in the ledger"),
}
