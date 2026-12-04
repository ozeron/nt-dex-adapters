"""Archive public RISEx frames and check each order book against the venue CRC32.

Usage: python3 scripts/capture_risex.py OUT.jsonl.gz [--markets 1 2] [--seconds N]
       [--reconnect-seconds N]

Each row has the local receive time in nanoseconds, the source URL, a connection ID, the
channel, and the original text in `raw`. Metadata rows carry no `raw`: `interruption` records
an unplanned disconnect with its reason and the last block seen on that connection, and
`checksum_mismatch` a book that failed its CRC32. The capture starts with the REST market list and
ends with the venue's REST trade history for the captured window, plus a second because the
venue's trade times are whole seconds, so trade IDs can be reconciled. A checksum mismatch is
recorded and the order book channel is resubscribed.
"""

import argparse
import asyncio
import binascii
from decimal import Decimal
import gzip
import json
import time
import urllib.request

from websockets.asyncio.client import connect
from websockets.exceptions import WebSocketException

WS = "wss://ws.rise.trade/ws"
REST = "https://api.rise.trade"
CHANNELS = ("orderbook", "trades", "oracle", "expected_funding_rate")
WEI = Decimal(10) ** 18


def checksum(book):
    bids = sorted(book["bids"].items(), reverse=True)
    asks = sorted(book["asks"].items())
    parts = []
    for i in range(max(len(bids), len(asks))):
        for side in (bids, asks):
            if i < len(side):
                price, quantity = side[i]
                parts += [str(int(price * WEI)), str(int(quantity * WEI))]
    return binascii.crc32(":".join(parts).encode()) & 0xFFFFFFFF


def apply(book, data):
    for side in ("bids", "asks"):
        for level in data.get(side) or []:
            price, quantity = Decimal(level["price"]), Decimal(level["quantity"])
            if quantity == 0:
                book[side].pop(price, None)
            else:
                book[side][price] = quantity


def get(path):
    request = urllib.request.Request(REST + path, headers={"User-Agent": "nt-dex-capture"})
    with urllib.request.urlopen(request, timeout=15) as response:
        return response.read().decode()


def history(write, channel, connection, markets, start, end):
    for market in markets:
        page = 1
        while True:
            path = (f"/v1/markets/id/{market}/trade-history?start_time={start}&end_time={end}"
                    f"&limit=1000&page={page}")
            raw = get(path)
            write(connection, channel, source=REST + path, raw=raw)
            if len(json.loads(raw)["data"].get("trades") or []) < 1000:
                break
            page += 1


async def run(args, archive):
    stats = dict(frames=0, checks=0, mismatches=0, connections=0)

    def write(connection, channel, source=WS, **fields):
        row = dict(ts_recv_ns=time.time_ns(), source=source, connection=connection,
                   channel=channel, **fields)
        archive.write(json.dumps(row, separators=(",", ":")) + "\n")

    write(None, "markets", source=REST + "/v1/markets", raw=get("/v1/markets"))
    start = time.time_ns()
    deadline = time.monotonic() + args.seconds
    while time.monotonic() < deadline:
        connection = stats["connections"]
        stats["connections"] += 1
        books = {}
        last_block = None
        until = deadline
        if args.reconnect_seconds:
            until = min(deadline, time.monotonic() + args.reconnect_seconds)
        try:
            async with connect(WS, max_size=None, ping_interval=20, ping_timeout=10) as socket:
                for channel in CHANNELS:
                    await socket.send(json.dumps(dict(
                        method="subscribe", params=dict(channel=channel, market_ids=args.markets))))
                while time.monotonic() < until:
                    try:
                        raw = await asyncio.wait_for(socket.recv(), timeout=until - time.monotonic())
                    except TimeoutError:
                        break
                    frame = json.loads(raw)
                    channel = frame.get("channel") or frame.get("method")
                    write(connection, channel, raw=raw)
                    stats["frames"] += 1
                    last_block = frame.get("block_number", last_block)
                    if frame.get("status") == "error":
                        raise ValueError(raw)
                    if channel != "orderbook" or frame.get("type") not in ("snapshot", "update"):
                        continue
                    market = frame["market_id"]
                    if frame["type"] == "snapshot":
                        books[market] = dict(bids={}, asks={})
                    book = books.get(market)
                    if book is None:
                        continue
                    apply(book, frame["data"])
                    if "checksum" in frame:
                        stats["checks"] += 1
                        if checksum(book) != frame["checksum"]:
                            stats["mismatches"] += 1
                            write(connection, "checksum_mismatch", market_id=market,
                                  block_number=frame["block_number"], log_index=frame["log_index"])
                            books.clear()
                            await socket.send(json.dumps(dict(
                                method="unsubscribe", params=dict(channel="orderbook"))))
                            await socket.send(json.dumps(dict(
                                method="subscribe",
                                params=dict(channel="orderbook", market_ids=args.markets))))
        except (WebSocketException, OSError, ValueError, KeyError) as error:
            write(connection, "interruption", reason=str(error), last_block=last_block)
            await asyncio.sleep(1)
    end = time.time_ns()
    history(write, "rest_trades", None, args.markets, start, end + 1_000_000_000)
    return stats


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("out")
    parser.add_argument("--markets", type=int, nargs="+", default=[1, 2])
    parser.add_argument("--seconds", type=int, default=60)
    parser.add_argument("--reconnect-seconds", type=int, default=0)
    args = parser.parse_args()
    with gzip.open(args.out, "wt") as archive:
        stats = asyncio.run(run(args, archive))
    print(json.dumps(stats))


if __name__ == "__main__":
    main()
