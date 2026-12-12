"""Archive public Kuru Spot V2 gateway frames for fixtures, replay and reconciliation.

Usage: python3 scripts/capture_kuru.py OUT.jsonl.gz [--symbols WETHUSDC ...] [--seconds N]
       [--reconnect-seconds N] [--depth-seconds N]

Each row has the local receive time in nanoseconds, the source URL, a connection ID and the
channel. Text frames keep their original text in `raw`; binary frames keep their bytes as
lowercase hex in `raw_hex` (8-byte big-endian subscription ID, then the `KXMD` payload). Sent
requests are rows with `"sent": true`. Metadata rows carry no payload: `interruption` records a
disconnect and its reason, and `gap` a frame whose `previousMarketSeq` does not link to the last
accepted sequence of its stream.

Every market gets `l2Delta@f`, `trades@f` and `bbo@f@1000`. The gateway allows 16 replay
subscriptions per connection (every `l2Delta`, and `trades` with a cursor), so markets are spread
over connections of `--markets-per-connection` each. The socket is closed and reopened
every `--reconnect-seconds`, so the archive holds startup and recovery examples. Trades always
resume from their last cursor; the book resumes from its cursor on odd connections and from a
fresh snapshot on even ones. The gateway `/api/depth` book (with its `market_seq`) is fetched for
every market every `--depth-seconds` as a checkpoint. The capture starts with the REST market
list and ends with REST trades and one-minute candles for the captured window.
"""

import argparse
import asyncio
import gzip
import json
import struct
import time
import urllib.request

from websockets.asyncio.client import connect
from websockets.exceptions import WebSocketException

WS = "wss://gateway.mainnet.kuru.io/ws"
GATEWAY = "https://gateway.mainnet.kuru.io"
DATA = "https://api.mainnet.kuru.io"
TOPICS = ("l2Delta@f", "trades@f", "bbo@f@1000")


def get(url):
    request = urllib.request.Request(url, headers={"User-Agent": "nt-dex-capture"})
    with urllib.request.urlopen(request, timeout=15) as response:
        return response.read().decode()


def header(payload):
    if payload[:4] != b"KXMD":
        raise ValueError("missing KXMD magic")
    kind = payload[5]
    epoch = struct.unpack(">Q", payload[8:16])[0]
    market = "0x" + payload[16:36].hex()
    seq = struct.unpack(">Q", payload[36:44])[0]
    prev = struct.unpack(">Q", payload[44:52])[0] if kind in (2, 3) else None
    return kind, epoch, market, seq, prev


def rejected_epoch(message, subs, cursors):
    if message.get("c") != "feed_epoch_mismatch":
        return None
    key = subs.pop(message.get("id"), None)
    if key is not None:
        cursors.pop(key, None)
    return key


async def run(args, archive):
    stats = dict(frames=0, gaps=0, connections=0, resyncs=0, resubs=0, depth=0, errors=0)

    def write(connection, channel, source=WS, **fields):
        row = dict(ts_recv_ns=time.time_ns(), source=source, connection=connection,
                   channel=channel, **fields)
        archive.write(json.dumps(row, separators=(",", ":")) + "\n")

    raw = get(f"{DATA}/api/v1/markets?status=active&limit=500")
    write(None, "markets", source=f"{DATA}/api/v1/markets?status=active&limit=500", raw=raw)
    markets = {m["symbol"]: m["marketAddress"] for m in json.loads(raw)["data"]}
    symbols = args.symbols or sorted(markets)
    missing = [s for s in symbols if s not in markets]
    if missing:
        raise SystemExit(f"unknown symbols {missing}")

    cursors = {}
    start = time.time()
    deadline = time.monotonic() + args.seconds

    async def depth_loop():
        while time.monotonic() < deadline:
            for symbol in symbols:
                url = f"{GATEWAY}/api/depth?symbol={symbol}&levels=200"
                try:
                    body = await asyncio.to_thread(get, url)
                    write(None, "depth", source=url, raw=body)
                    stats["depth"] += 1
                except OSError as error:
                    write(None, "rest_error", source=url, reason=str(error))
            await asyncio.sleep(args.depth_seconds)

    next_id = 1

    async def shard(names):
        nonlocal next_id
        while time.monotonic() < deadline:
            connection = stats["connections"]
            stats["connections"] += 1
            subs = {}
            until = min(deadline, time.monotonic() + args.reconnect_seconds)

            async def subscribe(socket, topic, market, resume):
                nonlocal next_id
                request = dict(op="sub", id=next_id, t=topic, m=market)
                cursor = cursors.get((topic, market))
                if resume and cursor and topic != "bbo@f@1000":
                    request.update(feedEpoch=cursor[0], seq=cursor[1])
                    cursors[(topic, market)] = (cursor[0], cursor[1], True)
                else:
                    cursors.pop((topic, market), None)
                subs[next_id] = (topic, market)
                next_id += 1
                text = json.dumps(request, separators=(",", ":"))
                write(connection, topic, raw=text, sent=True)
                await socket.send(text)

            try:
                async with connect(WS, max_size=None, ping_interval=20,
                                   ping_timeout=10) as socket:
                    for symbol in names:
                        for topic in TOPICS:
                            resume = topic == "trades@f" or connection % 2 == 1
                            await subscribe(socket, topic, markets[symbol], resume)
                    while time.monotonic() < until:
                        try:
                            frame = await asyncio.wait_for(socket.recv(),
                                                           timeout=until - time.monotonic())
                        except TimeoutError:
                            break
                        stats["frames"] += 1
                        if isinstance(frame, str):
                            message = json.loads(frame)
                            write(connection, message.get("op"), raw=frame)
                            if message.get("op") == "resync" and "m" in message:
                                stats["resyncs"] += 1
                                await subscribe(socket, message["t"], message["m"].lower(),
                                                False)
                            elif message.get("op") == "resub":
                                stats["resubs"] += 1
                                topic, market = subs.pop(message["id"])
                                await subscribe(socket, topic, market, True)
                            elif message.get("op") == "err":
                                stats["errors"] += 1
                                rejected = rejected_epoch(message, subs, cursors)
                                if rejected is not None:
                                    topic, market = rejected
                                    write(connection, "interruption", topic=topic, market=market,
                                          reason="feed_epoch_mismatch; cursor discarded; coverage gap")
                                    await subscribe(socket, topic, market, False)
                            continue
                        sid = struct.unpack(">Q", frame[:8])[0]
                        topic, market = subs.get(sid, ("unknown", None))
                        write(connection, topic, raw_hex=frame.hex())
                        kind, epoch, frame_market, seq, prev = header(frame[8:])
                        key = (topic, frame_market)
                        if kind == 1:
                            cursors[key] = (epoch, seq, True)
                        elif kind in (2, 3):
                            last = cursors.get(key)
                            if last:
                                linked = (prev or 0) <= last[1] if last[2] else prev == last[1]
                                if last[0] != epoch or seq <= last[1] or not linked:
                                    stats["gaps"] += 1
                                    write(connection, "gap", topic=topic, market=frame_market,
                                          last=list(last), epoch=epoch, seq=seq, prev=prev)
                            cursors[key] = (epoch, seq, False)
                    await socket.close()
            except (WebSocketException, OSError, ValueError, KeyError) as error:
                write(connection, "interruption", reason=str(error))
                await asyncio.sleep(1)

    depth_task = asyncio.create_task(depth_loop())
    shards = [symbols[i:i + args.markets_per_connection]
              for i in range(0, len(symbols), args.markets_per_connection)]
    await asyncio.gather(*(shard(names) for names in shards))
    depth_task.cancel()
    end = time.time()

    for symbol in symbols:
        market = markets[symbol]
        cursor = None
        while True:
            url = (f"{DATA}/api/v1/markets/{market}/trades?limit=1000"
                   f"&from={int(start) - 1}&to={int(end) + 2}")
            if cursor:
                url += f"&cursor={cursor}"
            body = get(url)
            write(None, "rest_trades", source=url, raw=body)
            cursor = json.loads(body)["pagination"]["nextCursor"]
            if not cursor:
                break
        url = (f"{DATA}/api/v1/markets/{market}/candles?interval=1m"
               f"&from={int(start) // 60 * 60}&to={int(end) + 60}&limit=5000")
        write(None, "rest_candles", source=url, raw=get(url))
    return stats


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("out")
    parser.add_argument("--symbols", nargs="+")
    parser.add_argument("--seconds", type=int, default=60)
    parser.add_argument("--reconnect-seconds", type=int, default=1800)
    parser.add_argument("--depth-seconds", type=int, default=60)
    parser.add_argument("--markets-per-connection", type=int, default=5)
    args = parser.parse_args()
    with gzip.open(args.out, "wt") as archive:
        stats = asyncio.run(run(args, archive))
    print(json.dumps(stats))


if __name__ == "__main__":
    main()
