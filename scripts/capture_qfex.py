"""Archive public QFEX book/trade frames with connection IDs and handover markers."""

import argparse
import asyncio
import contextlib
from decimal import Decimal
import gzip
import json
import time

from websockets.asyncio.client import connect
from websockets.exceptions import WebSocketException

URL = "wss://mds.qfex.com"
CHANNELS = ("level2", "trade")


def valid_book(frame):
    for side in ("bid", "ask"):
        levels = frame[side]
        if len(levels) > 20:
            return False
        prices = [Decimal(price) for price, size in levels]
        if any(price <= 0 or Decimal(size) <= 0 for price, (_, size) in zip(prices, levels)):
            return False
        if prices != sorted(set(prices), reverse=side == "bid"):
            return False
    return not (frame["bid"] and frame["ask"] and
                Decimal(frame["bid"][0][0]) >= Decimal(frame["ask"][0][0]))


async def run(args, archive):
    next_epoch = 0
    active = None

    def write(epoch, channel, **fields):
        row = dict(ts_recv_ns=time.time_ns(), source=URL, connection=epoch,
                   channel=channel, **fields)
        archive.write(json.dumps(row, separators=(",", ":")) + "\n")

    async def reader(epoch, ready):
        pending = {(ch, symbol) for ch in CHANNELS for symbol in args.symbol}
        books = set(args.symbol)
        previous = None
        try:
            async with connect(URL, ping_interval=10, ping_timeout=2, close_timeout=1) as socket:
                await socket.send(json.dumps(dict(type="subscribe", channels=CHANNELS, symbols=args.symbol)))
                await asyncio.wait_for(await socket.ping(), timeout=2)
                async for raw in socket:
                    frame = json.loads(raw)
                    channel = frame["type"]
                    write(epoch, channel, raw=raw)
                    if channel == "subscribed":
                        pending.difference_update((ch, sym) for ch in frame["channels"] for sym in frame["symbols"])
                    elif channel == "error":
                        raise ValueError(raw)
                    elif channel in CHANNELS:
                        seq = frame["sequence"]
                        if previous is not None and seq != previous + 1:
                            raise ValueError(f"sequence gap {previous} -> {seq}")
                        previous = seq
                        if channel == "level2":
                            if not valid_book(frame):
                                raise ValueError("invalid replacement snapshot")
                            books.discard(frame["symbol"])
                    if not pending and not books:
                        ready.set()
                raise ConnectionError("feed closed")
        except (WebSocketException, OSError, TimeoutError, ValueError, KeyError, ArithmeticError) as error:
            write(epoch, "interruption", reason=str(error))
        finally:
            ready.set()

    async def stop(task):
        if task:
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task

    try:
        async with asyncio.timeout(args.seconds):
            while True:
                next_epoch += 1
                ready = asyncio.Event()
                candidate = asyncio.create_task(reader(next_epoch, ready))
                try:
                    try:
                        await asyncio.wait_for(ready.wait(), timeout=10)
                        if candidate.done():
                            await candidate
                            raise ConnectionError("candidate ended")
                    except (TimeoutError, ConnectionError) as error:
                        write(next_epoch, "handover_failed", reason=str(error))
                    else:
                        old = active
                        active = candidate
                        candidate = None
                        write(next_epoch, "active")
                        archive.flush()
                        await stop(old)
                finally:
                    await stop(candidate)
                if active is None or active.done():
                    if active:
                        await active
                    await asyncio.sleep(1)
                else:
                    await asyncio.wait([active], timeout=args.rotate_seconds)
    except TimeoutError:
        pass
    finally:
        await stop(active)
        write(next_epoch, "end")
    if active is None:
        raise RuntimeError("capture ended before a connection became ready")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", help="new gzip JSONL file")
    parser.add_argument("symbol", nargs="+")
    parser.add_argument("--seconds", type=int, required=True)
    parser.add_argument("--rotate-seconds", type=int, default=None)
    args = parser.parse_args()
    if args.seconds <= 0 or (args.rotate_seconds is not None and args.rotate_seconds <= 0):
        parser.error("durations must be positive")
    with gzip.open(args.output, "xt") as archive:
        asyncio.run(run(args, archive))


if __name__ == "__main__":
    main()
