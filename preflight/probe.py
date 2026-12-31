"""Feasibility probe: capture live aggTrades, check ID continuity, check REST replay by fromId.

Usage: python probe.py [seconds]
Writes capture-<UTC start>.jsonl next to this file, one raw event per line plus
the local receive time (recv_ms).
"""

import asyncio
import json
import sys
import time
import urllib.request
from datetime import UTC, datetime
from itertools import pairwise
from pathlib import Path

import websockets

WS_URL = "wss://data-stream.binance.vision/ws/btcusdt@aggTrade"
REST_URL = "https://data-api.binance.vision/api/v3/aggTrades?symbol=BTCUSDT&fromId={}&limit=1000"


async def capture(seconds: float, path: Path) -> list[dict]:
    trades = []
    deadline = time.monotonic() + seconds
    async with websockets.connect(WS_URL, open_timeout=20) as ws:
        print(f"connected, capturing {seconds:.0f}s to {path}", flush=True)
        with path.open("w", encoding="utf-8") as out:
            while (left := deadline - time.monotonic()) > 0:
                try:
                    raw = await asyncio.wait_for(ws.recv(), timeout=left)
                except TimeoutError:
                    break
                event = json.loads(raw)
                event["recv_ms"] = time.time_ns() // 1_000_000
                out.write(json.dumps(event) + "\n")
                out.flush()
                trades.append(event)
    return trades


def check_ids(trades: list[dict]) -> bool:
    ids = [t["a"] for t in trades]
    steps = [(a, b) for a, b in pairwise(ids) if b != a + 1]
    print(
        f"trades={len(ids)} first={ids[0]} last={ids[-1]} "
        f"unique={len(set(ids))} non-consecutive steps={len(steps)} {steps[:5]}"
    )
    return not steps


def check_rest(trades: list[dict]) -> bool:
    start = trades[0]["a"]
    with urllib.request.urlopen(REST_URL.format(start), timeout=20) as resp:
        rows = json.load(resp)
    if not rows:
        print("REST returned no rows")
        return False
    rest = {r["a"]: r for r in rows}
    consecutive = all(b["a"] == a["a"] + 1 for a, b in pairwise(rows))
    fields = ("p", "q", "f", "l", "T", "m")
    shared = [t for t in trades if t["a"] in rest]
    differing = [t["a"] for t in shared if any(t[k] != rest[t["a"]][k] for k in fields)]
    print(
        f"REST asked fromId={start} got first={rows[0]['a']} rows={len(rows)} "
        f"consecutive={consecutive} compared={len(shared)} differing={len(differing)}"
    )
    return rows[0]["a"] == start and consecutive and bool(shared) and not differing


def main() -> int:
    seconds = float(sys.argv[1]) if len(sys.argv) > 1 else 600
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    path = Path(__file__).resolve().parent / f"capture-{stamp}.jsonl"
    trades = asyncio.run(capture(seconds, path))
    print(f"1. live feed delivers trades: {'PASS' if trades else 'FAIL'}")
    if not trades:
        return 1
    ids_ok = check_ids(trades)
    print(f"2. IDs have no gaps: {'PASS' if ids_ok else 'FAIL'}")
    rest_ok = check_rest(trades)
    print(f"3. REST starts from saved ID and matches: {'PASS' if rest_ok else 'FAIL'}")
    print(f"sample event: {json.dumps(trades[0])}")
    return 0 if ids_ok and rest_ok else 1


if __name__ == "__main__":
    sys.exit(main())
