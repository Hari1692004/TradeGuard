"""Command line entry point. Commands are added by the PRs that implement them."""

import argparse
from collections.abc import Sequence
from importlib.metadata import version


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="tradeguard")
    parser.add_argument("--version", action="version", version=version("tradeguard"))
    parser.parse_args(argv)
    parser.print_help()
    return 0
