"""Archive public GRVT market-data frames with connection IDs and recovery markers.

Rows are gzip JSONL: ts_recv_ns, source, connection, kind (ws|meta|rest), raw.
The socket reconnects after a close, an error, or a per-selector sequence gap,
so a long session also records restart snapshots. SIGTERM, SIGHUP and SIGINT
close the archive cleanly and record the signal in the `session_end` row.
"""

import argparse
import asyncio
import gzip
import json
import signal
import sys
import time
import urllib.request

from websockets.asyncio.client import connect
from websockets.exceptions import WebSocketException

WS_URL = "wss://market-data.grvt.io/ws/full"
REST_URL = "https://market-data.grvt.io/full/v1/"
STREAMS = (("v1.book.d", "100"), ("v1.trade", "500"), ("v1.mini.d", "0"), ("v1.ticker.d", "1000"))


def rest(path, body):
    request = urllib.request.Request(
        REST_URL + path, data=json.dumps(body).encode(),
        headers={"content-type": "application/json", "user-agent": "nt-dex-capture"})
    with urllib.request.urlopen(request, timeout=15) as response:
        return response.read().decode()


async def run(args, archive):
    deadline = time.monotonic() + args.seconds
    epoch = 0

    def write(connection, kind, source, raw):
        row = dict(ts_recv_ns=time.time_ns(), source=source, connection=connection, kind=kind, raw=raw)
        archive.write(json.dumps(row, separators=(",", ":")) + "\n")

    write(None, "meta", "session_start", json.dumps(dict(symbols=args.symbol, seconds=args.seconds)))
    reason = "deadline"
    try:
        write(None, "rest", REST_URL + "all_instruments",
              rest("all_instruments", {"kind": ["PERPETUAL"], "is_active": True}))
        while time.monotonic() < deadline:
            epoch += 1
            last = {}
            try:
                async with connect(WS_URL, ping_interval=10, ping_timeout=5, close_timeout=1,
                                   max_size=None, user_agent_header="nt-dex-capture") as socket:
                    write(epoch, "meta", "ws_open", WS_URL)
                    for index, (stream, rate) in enumerate(STREAMS):
                        selectors = [f"{symbol}@{rate}" for symbol in args.symbol]
                        await socket.send(json.dumps(dict(jsonrpc="2.0", method="subscribe",
                                                          params=dict(stream=stream, selectors=selectors),
                                                          id=index + 1)))
                    while (remaining := deadline - time.monotonic()) > 0:
                        raw = await asyncio.wait_for(socket.recv(), timeout=min(remaining, 30))
                        write(epoch, "ws", WS_URL, raw)
                        frame = json.loads(raw)
                        if "error" in frame or "code" in frame:
                            raise ValueError(raw)
                        if "result" in frame:
                            result = frame["result"]
                            for sub, first in zip(result.get("subs", []), result.get("first_sequence_number", [])):
                                last[(result["stream"], sub)] = int(first) - 1
                            continue
                        key = (frame["stream"], frame["selector"])
                        seq = int(frame["sequence_number"])
                        if seq == 0 or key not in last:
                            continue
                        if seq <= last[key]:
                            write(epoch, "meta", "duplicate", f"{key} {seq} <= {last[key]}")
                        elif seq != last[key] + 1:
                            write(epoch, "meta", "gap", f"{key} {last[key]} -> {seq}")
                            raise ValueError(f"sequence gap {key}")
                        else:
                            last[key] = seq
            except (OSError, ValueError, asyncio.TimeoutError, WebSocketException) as error:
                if isinstance(error, asyncio.TimeoutError) and time.monotonic() >= deadline:
                    break
                write(epoch, "meta", "interruption", repr(error))
                await asyncio.sleep(2)
    except asyncio.CancelledError:
        reason = STOP.get("signal", "cancelled")
        raise
    except Exception as error:
        reason = repr(error)
        raise
    finally:
        write(None, "meta", "session_end", reason)


STOP = {}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("output")
    parser.add_argument("symbol", nargs="+")
    parser.add_argument("--seconds", type=int, default=3600)
    args = parser.parse_args()
    with gzip.open(args.output, "wt", encoding="utf-8") as archive:

        async def supervised():
            capture = asyncio.create_task(run(args, archive))
            loop = asyncio.get_running_loop()
            for sig in (signal.SIGTERM, signal.SIGHUP, signal.SIGINT):
                loop.add_signal_handler(sig, lambda sig=sig: (STOP.setdefault("signal", sig.name), capture.cancel()))

            async def flusher():
                while True:
                    await asyncio.sleep(5)
                    archive.flush()
            flush = asyncio.create_task(flusher())
            try:
                await capture
            except asyncio.CancelledError:
                pass
            finally:
                flush.cancel()

        asyncio.run(supervised())
    sys.exit(128 + signal.Signals[STOP["signal"]].value if "signal" in STOP else 0)


if __name__ == "__main__":
    main()
