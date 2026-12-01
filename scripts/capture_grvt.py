"""Archive public GRVT market-data frames with connection IDs and recovery markers.

Rows are gzip JSONL: ts_recv_ns, source, connection, kind (ws|meta|rest), raw. Sent subscribe
requests are `ws` rows with `sent: true`. Subscriptions use global sequence numbers.

Every requested `stream`/`selector` follows the adapter's rules in `crates/grvt/src/sync.rs`. Only
the reply to its latest request, matched by JSON-RPC id, arms it. The reply's
`latest_sequence_number` anchors it and `num_snapshots` declares how many sequence-0 frames follow;
zero declared snapshots completes it at once. The first delta's prev must be at or below the
anchor, every later prev must equal the last accepted sequence, and a sequence at or below the last
one is a duplicate. A delta before the declared snapshot is complete, an undeclared snapshot frame
or a broken chain records a `gap` row and resubscribes that selector on the same socket
(`resubscribe` row). More than three resubscriptions of one selector within a minute, a close or an
error reconnects. A failed `all_instruments` request records an `interruption` and is retried the same
way until it succeeds once.

A selector is ready once its snapshot is complete, and stops being ready at a gap or a reconnect.
SIGTERM, SIGHUP and SIGINT close the archive cleanly and record the signal in the `session_end` row.
`session_end` is JSON with the reason, the number of feed frames and interruptions, and each
selector's acknowledgement, readiness and ready seconds. The run is complete when every requested
selector became ready and was still ready at the deadline; otherwise it is incomplete and exits 3.
A signal exits 128 + its number; an error exits 1.
"""

import argparse
import asyncio
import gzip
import http.client
import json
import signal
import sys
import time
import urllib.request

WS_URL = "wss://market-data.grvt.io/ws/full"
REST_URL = "https://market-data.grvt.io/full/v1/"
STREAMS = (("v1.book.d", "100"), ("v1.trade", "500"), ("v1.mini.d", "0"), ("v1.ticker.d", "1000"))
SNAPSHOT, COMPLETE, DELIVER, SKIP, GAP = "snapshot", "snapshot_complete", "deliver", "skip", "gap"
RETRY_SECONDS = 2


def rest(path, body):
    request = urllib.request.Request(
        REST_URL + path, data=json.dumps(body).encode(),
        headers={"content-type": "application/json", "user-agent": "nt-dex-capture"})
    with urllib.request.urlopen(request, timeout=15) as response:
        return response.read().decode()


def subscribe(stream, selectors, ident):
    return json.dumps(dict(jsonrpc="2.0", method="subscribe", id=ident,
                           params=dict(stream=stream, selectors=selectors, use_global_sequence_number=True)))


class Selector:
    def __init__(self):
        self.request = None
        self.latest = None
        self.last = None
        self.snapshots_left = 0

    def requested(self, request):
        self.__init__()
        self.request = request

    def acknowledged(self, request, latest, snapshots):
        if self.request != request or self.latest is not None:
            return False
        self.latest = latest
        self.snapshots_left = snapshots
        return True

    @property
    def floor(self):
        return self.latest if self.last is None else self.last

    def step(self, sequence, prev):
        if self.latest is None:
            return SKIP
        if sequence == 0:
            if self.snapshots_left == 0:
                return GAP
            self.snapshots_left -= 1
            return COMPLETE if self.snapshots_left == 0 else SNAPSHOT
        if sequence <= self.floor:
            return SKIP
        chained = prev <= self.latest if self.last is None else prev == self.last
        if self.snapshots_left > 0 or not chained:
            return GAP
        self.last = sequence
        return DELIVER


class Tracker:
    def __init__(self, symbols, clock=time.monotonic):
        self.clock = clock
        self.keys = [(stream, f"{symbol}@{rate}") for stream, rate in STREAMS for symbol in symbols]
        self.selectors = {key: Selector() for key in self.keys}
        self.coverage = {key: dict(acknowledged=False, ready=False, since=None, seconds=0.0, readies=0, gaps=0)
                         for key in self.keys}
        self.resyncs = {}
        self.ident = 0
        self.feed_frames = 0

    def ready(self, key, value):
        entry = self.coverage[key]
        now = self.clock()
        if entry["ready"] and not value:
            entry["seconds"] += now - entry["since"]
            entry["since"] = None
        elif value and not entry["ready"]:
            entry["since"] = now
            entry["readies"] += 1
        entry["ready"] = value

    def connect(self):
        for key in self.keys:
            self.ready(key, False)
            self.selectors[key] = Selector()

    def request(self, stream, selectors):
        self.ident += 1
        for selector in selectors:
            self.selectors[(stream, selector)].requested(self.ident)
        return subscribe(stream, list(selectors), self.ident)

    def receive(self, raw):
        """Returns (meta rows, keys to resubscribe) for one received frame."""
        frame = json.loads(raw)
        if "error" in frame or "code" in frame:
            raise ValueError(raw)
        if "result" in frame:
            return self.reply(frame), []
        if "stream" not in frame or "selector" not in frame:
            return [], []
        self.feed_frames += 1
        key = (frame["stream"], frame["selector"])
        selector = self.selectors.get(key)
        if selector is None:
            return [], []
        seq, prev = int(frame["sequence_number"]), int(frame["prev_sequence_number"])
        step = selector.step(seq, prev)
        if step == COMPLETE:
            self.ready(key, True)
        if step == SKIP and selector.latest is not None:
            return [("duplicate", f"{key} {seq} <= {selector.floor}")], []
        if step != GAP:
            return [], []
        self.ready(key, False)
        self.coverage[key]["gaps"] += 1
        now = self.clock()
        recent = [t for t in self.resyncs.get(key, []) if now - t < 60] + [now]
        self.resyncs[key] = recent
        if len(recent) > 3:
            raise ValueError(f"repeated sequence gaps {key}")
        row = f"{key} last {selector.last} latest {selector.latest} snapshots left {selector.snapshots_left}" \
              f" -> seq {seq} prev {prev}"
        return [("gap", row)], [key]

    def reply(self, frame):
        result, ident = frame["result"], frame.get("id")
        if not isinstance(result, dict) or "stream" not in result:
            return []
        subs = result.get("subs", [])
        latest = result.get("latest_sequence_number", [])
        snapshots = result.get("num_snapshots", [])
        if not len(subs) == len(latest) == len(snapshots):
            raise ValueError(f"subscribe reply arrays do not match its subs: {frame}")
        rows = []
        for sub, top, count in zip(subs, latest, snapshots):
            key = (result["stream"], sub)
            selector = self.selectors.get(key)
            if selector is None or not selector.acknowledged(ident, int(top), int(count)):
                rows.append(("stale_reply", f"{key} id {ident}"))
                continue
            self.coverage[key]["acknowledged"] = True
            if int(count) == 0:
                self.ready(key, True)
        return rows

    def finish(self):
        now = self.clock()
        for entry in self.coverage.values():
            if entry["ready"]:
                entry["seconds"] += now - entry["since"]
                entry["since"] = now
        never = [f"{s} {sel}" for (s, sel), c in self.coverage.items() if not c["readies"]]
        lost = [f"{s} {sel}" for (s, sel), c in self.coverage.items() if c["readies"] and not c["ready"]]
        reasons = ([f"never ready: {', '.join(never)}"] if never else []) + \
                  ([f"not ready at the end: {', '.join(lost)}"] if lost else [])
        selectors = {f"{s} {sel}": dict(acknowledged=c["acknowledged"], ready=c["ready"], readies=c["readies"],
                                        gaps=c["gaps"], ready_seconds=round(c["seconds"], 3))
                     for (s, sel), c in self.coverage.items()}
        return ("incomplete: " + "; ".join(reasons)) if reasons else "deadline", selectors


async def run(args, archive, stopped=lambda: None):
    """Captures until the deadline and returns the `session_end` reason; `stopped` names a signal."""
    from websockets.asyncio.client import connect
    from websockets.exceptions import WebSocketException

    deadline = time.monotonic() + args.seconds
    epoch = 0
    tracker = Tracker(args.symbol)

    def write(connection, kind, source, raw, sent=False):
        row = dict(ts_recv_ns=time.time_ns(), source=source, connection=connection, kind=kind, raw=raw)
        if sent:
            row["sent"] = True
        archive.write(json.dumps(row, separators=(",", ":")) + "\n")

    write(None, "meta", "session_start", json.dumps(dict(symbols=args.symbol, seconds=args.seconds)))
    reason = "deadline"
    interruptions = 0
    instruments = None
    try:
        while time.monotonic() < deadline:
            connection = None
            try:
                if instruments is None:
                    instruments = rest("all_instruments", {"kind": ["PERPETUAL"], "is_active": True})
                    write(None, "rest", REST_URL + "all_instruments", instruments)
                epoch += 1
                connection = epoch
                tracker.connect()
                async with connect(WS_URL, ping_interval=10, ping_timeout=5, close_timeout=1,
                                   max_size=None, user_agent_header="nt-dex-capture") as socket:
                    write(epoch, "meta", "ws_open", WS_URL)

                    async def send(message):
                        await socket.send(message)
                        write(epoch, "ws", WS_URL, message, sent=True)

                    for stream, rate in STREAMS:
                        await send(tracker.request(stream, [f"{symbol}@{rate}" for symbol in args.symbol]))
                    while (remaining := deadline - time.monotonic()) > 0:
                        raw = await asyncio.wait_for(socket.recv(), timeout=min(remaining, 30))
                        write(epoch, "ws", WS_URL, raw)
                        rows, resubscribe = tracker.receive(raw)
                        for kind, text in rows:
                            write(epoch, "meta", kind, text)
                        for stream, selector in resubscribe:
                            await send(tracker.request(stream, [selector]))
                            write(epoch, "meta", "resubscribe", f"{(stream, selector)}")
            except (OSError, ValueError, http.client.HTTPException, asyncio.TimeoutError,
                    WebSocketException) as error:
                if isinstance(error, asyncio.TimeoutError) and time.monotonic() >= deadline:
                    break
                interruptions += 1
                write(connection, "meta", "interruption", repr(error))
                await asyncio.sleep(RETRY_SECONDS)
    except asyncio.CancelledError:
        reason = stopped() or "cancelled"
        raise
    except Exception as error:
        reason = repr(error)
        raise
    finally:
        outcome, selectors = tracker.finish()
        if reason == "deadline":
            reason = outcome
        write(None, "meta", "session_end", json.dumps(dict(
            reason=reason, feed_frames=tracker.feed_frames, interruptions=interruptions, selectors=selectors)))
    return reason


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("output")
    parser.add_argument("symbol", nargs="+")
    parser.add_argument("--seconds", type=int, default=3600)
    args = parser.parse_args()
    stop = []
    with gzip.open(args.output, "wt", encoding="utf-8", compresslevel=6) as archive:

        async def supervised():
            capture = asyncio.create_task(run(args, archive, lambda: stop[0].name if stop else None))
            loop = asyncio.get_running_loop()
            for sig in (signal.SIGTERM, signal.SIGHUP, signal.SIGINT):
                loop.add_signal_handler(sig, lambda sig=sig: (stop or stop.append(sig), capture.cancel()))

            async def flusher():
                while True:
                    await asyncio.sleep(5)
                    archive.flush()
            flush = asyncio.create_task(flusher())
            try:
                return await capture
            except asyncio.CancelledError:
                return None
            finally:
                flush.cancel()

        reason = asyncio.run(supervised())
    if stop:
        sys.exit(128 + stop[0].value)
    sys.exit(0 if reason == "deadline" else 3)


if __name__ == "__main__":
    main()
