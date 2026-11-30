"""Archive public GRVT market-data frames with connection IDs and recovery markers.

Rows are gzip JSONL: ts_recv_ns, source, connection, kind (ws|meta|rest), raw. Subscriptions use
global sequence numbers. A broken prev_sequence_number chain records a `gap` row and resubscribes
that selector on the same socket (`resubscribe` row); frames of the old subscription that arrive
before the new reply are skipped. More than three resubscriptions of one selector within a minute,
a close or an error reconnects. SIGTERM, SIGHUP and SIGINT close the archive cleanly and record the
signal in the `session_end` row. `session_end` is JSON with the reason and the number of feed
frames and interruptions. A run that ends without a single feed frame is incomplete and exits 3;
a signal exits 128 + its number; an error exits 1.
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


def subscribe(stream, selectors, ident):
    return json.dumps(dict(jsonrpc="2.0", method="subscribe", id=ident,
                           params=dict(stream=stream, selectors=selectors, use_global_sequence_number=True)))


async def run(args, archive):
    deadline = time.monotonic() + args.seconds
    epoch = 0

    def write(connection, kind, source, raw):
        row = dict(ts_recv_ns=time.time_ns(), source=source, connection=connection, kind=kind, raw=raw)
        archive.write(json.dumps(row, separators=(",", ":")) + "\n")

    write(None, "meta", "session_start", json.dumps(dict(symbols=args.symbol, seconds=args.seconds)))
    reason = "deadline"
    totals = dict(feed_frames=0, interruptions=0)
    try:
        write(None, "rest", REST_URL + "all_instruments",
              rest("all_instruments", {"kind": ["PERPETUAL"], "is_active": True}))
        while time.monotonic() < deadline:
            epoch += 1
            state = {}
            resyncs = {}
            ident = 0
            try:
                async with connect(WS_URL, ping_interval=10, ping_timeout=5, close_timeout=1,
                                   max_size=None, user_agent_header="nt-dex-capture") as socket:
                    write(epoch, "meta", "ws_open", WS_URL)
                    for stream, rate in STREAMS:
                        ident += 1
                        await socket.send(subscribe(stream, [f"{symbol}@{rate}" for symbol in args.symbol], ident))
                    while (remaining := deadline - time.monotonic()) > 0:
                        raw = await asyncio.wait_for(socket.recv(), timeout=min(remaining, 30))
                        write(epoch, "ws", WS_URL, raw)
                        frame = json.loads(raw)
                        if "error" in frame or "code" in frame:
                            raise ValueError(raw)
                        if "stream" in frame and "selector" in frame:
                            totals["feed_frames"] += 1
                        if "result" in frame:
                            result = frame["result"]
                            for sub, latest in zip(result.get("subs", []), result.get("latest_sequence_number", [])):
                                state[(result["stream"], sub)] = dict(latest=int(latest), last=None, snapshot=False)
                            continue
                        key = (frame["stream"], frame["selector"])
                        seq, prev = int(frame["sequence_number"]), int(frame["prev_sequence_number"])
                        entry = state.get(key)
                        if entry is None:
                            continue
                        if seq == 0:
                            entry["snapshot"] = True
                            continue
                        last = entry["last"] if entry["last"] is not None else entry["latest"]
                        if seq <= last:
                            write(epoch, "meta", "duplicate", f"{key} {seq} <= {last}")
                            continue
                        chained = prev <= entry["latest"] if entry["last"] is None else prev == entry["last"]
                        if entry["snapshot"] and chained:
                            entry["last"] = seq
                            continue
                        write(epoch, "meta", "gap", f"{key} last {last} -> seq {seq} prev {prev}")
                        recent = [t for t in resyncs.get(key, []) if time.monotonic() - t < 60] + [time.monotonic()]
                        resyncs[key] = recent
                        if len(recent) > 3:
                            raise ValueError(f"repeated sequence gaps {key}")
                        del state[key]
                        ident += 1
                        await socket.send(subscribe(key[0], [key[1]], ident))
                        write(epoch, "meta", "resubscribe", f"{key}")
            except (OSError, ValueError, asyncio.TimeoutError, WebSocketException) as error:
                if isinstance(error, asyncio.TimeoutError) and time.monotonic() >= deadline:
                    break
                totals["interruptions"] += 1
                write(epoch, "meta", "interruption", repr(error))
                await asyncio.sleep(2)
    except asyncio.CancelledError:
        reason = STOP.get("signal", "cancelled")
        raise
    except Exception as error:
        reason = repr(error)
        raise
    finally:
        if reason == "deadline" and totals["feed_frames"] == 0:
            reason = "incomplete: no feed frames"
        TOTALS.update(totals, reason=reason)
        write(None, "meta", "session_end", json.dumps(dict(reason=reason, **totals)))


STOP = {}
TOTALS = {}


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
    if "signal" in STOP:
        sys.exit(128 + signal.Signals[STOP["signal"]].value)
    sys.exit(0 if TOTALS.get("reason") == "deadline" else 3)


if __name__ == "__main__":
    main()
