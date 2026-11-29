"""Archive raw public TxFlow frames from /ws and /api-ws, plus REST snapshots, to gzip JSONL.

Each row carries `source`, `channel`, `ts_recv_ns` and the original text in `raw`.
Usage: python3 scripts/capture_txflow.py out.jsonl.gz 1 2 --seconds 600
Coins are perpMeta `index` values. Needs Python 3.11+ and `websockets>=14`.
`activeAssetCtx` serves only the last coin subscribed on a socket; `allAssetCtxs` covers every market.
"""

import argparse
import asyncio
import gzip
import http.client
import json
import time
import urllib.request

from websockets.asyncio.client import connect
from websockets.exceptions import WebSocketException

HOST = "rpc.txflow.com"
WS_CHANNELS = ("l2Book", "l2BookDepth", "bbo", "trades", "activeAssetCtx")
REST_EVERY_SECS = 60


def post_info(body):
    request = urllib.request.Request(
        f"https://{HOST}/info",
        data=json.dumps(body).encode(),
        headers={"Content-Type": "application/json", "x-api-version": "2026-08-16", "User-Agent": "nt-dex-adapters/0.1"},
    )
    with urllib.request.urlopen(request, timeout=10) as response:
        return response.read().decode()


async def run(args, archive):
    def write(source, channel, raw, **extra):
        row = dict(source=source, channel=channel, ts_recv_ns=time.time_ns(), raw=raw, **extra)
        archive.write(json.dumps(row, separators=(",", ":")) + "\n")

    meta = json.loads(post_info({"type": "perpMeta", "includeDelisted": False}))
    names = {str(m["index"]): m["baseCurrency"] for m in meta["data"]["universe"]}
    write(f"https://{HOST}/info", "perpMeta", json.dumps(meta, separators=(",", ":")))

    async def node_ws(connection):
        url = f"wss://{HOST}/ws"
        async with connect(url, ping_interval=None, max_size=None) as socket:
            for coin in args.coin:
                for channel in WS_CHANNELS:
                    sub = {"type": channel, "coin": coin}
                    await socket.send(json.dumps({"method": "subscribe", "type": channel, "subscription": sub}))
            sub = {"type": "allAssetCtxs"}
            await socket.send(json.dumps({"method": "subscribe", "type": "allAssetCtxs", "subscription": sub}))

            async def pinger():
                while True:
                    await socket.send('{"method":"ping"}')
                    await asyncio.sleep(10)

            ping_task = asyncio.create_task(pinger())
            try:
                async for raw in socket:
                    frame = json.loads(raw)
                    channel = frame.get("channel") or frame.get("method") or frame.get("type") or "?"
                    write(url, channel, raw, connection=connection)
            finally:
                ping_task.cancel()
                await asyncio.gather(ping_task, return_exceptions=True)

    async def api_ws(connection):
        url = f"wss://{HOST}/api-ws"
        async with connect(url, ping_interval=None, max_size=None) as socket:
            for coin in args.coin:
                sub = {"type": "ticker", "coin": names[coin], "instrumentId": int(coin)}
                await socket.send(json.dumps({"method": "subscribe", "subscription": sub}))
                sub = {"type": "trades", "coin": coin}
                await socket.send(json.dumps({"method": "subscribe", "subscription": sub}))

            async def pinger():
                while True:
                    await socket.send('{"method":"ping"}')
                    await asyncio.sleep(10)

            ping_task = asyncio.create_task(pinger())
            try:
                async for raw in socket:
                    channel = json.loads(raw).get("channel", "?")
                    write(url, channel, raw, connection=connection)
            finally:
                ping_task.cancel()
                await asyncio.gather(ping_task, return_exceptions=True)

    async def poll(body):
        url = f"https://{HOST}/info"
        try:
            raw = await asyncio.to_thread(post_info, body)
        except (OSError, http.client.HTTPException) as error:
            write(url, "interruption", repr(error), request=body)
            return
        write(url, f"rest-{body['type']}", raw, request=body)

    async def rest_poller():
        while True:
            for coin in args.coin:
                for kind in ("l2Book", "activeAssetCtx", "trades"):
                    body = {"type": kind, "coin": coin}
                    await poll(body)
                body = {"type": "marketTicker", "instrumentId": int(coin)}
                await poll(body)
            archive.flush()
            await asyncio.sleep(REST_EVERY_SECS)

    async def capture_socket(path, read):
        connection = 0
        while True:
            try:
                await read(connection)
                reason = "stream closed"
            except (OSError, WebSocketException) as error:
                reason = repr(error)
            write(f"wss://{HOST}/{path}", "interruption", reason, connection=connection)
            connection += 1
            await asyncio.sleep(1)

    try:
        async with asyncio.timeout(args.seconds), asyncio.TaskGroup() as group:
            group.create_task(capture_socket("ws", node_ws))
            group.create_task(capture_socket("api-ws", api_ws))
            group.create_task(rest_poller())
    except TimeoutError:
        pass


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("out")
    parser.add_argument("coin", nargs="+")
    parser.add_argument("--seconds", type=float, default=600)
    args = parser.parse_args()
    with gzip.open(args.out, "wt") as archive:
        asyncio.run(run(args, archive))


if __name__ == "__main__":
    main()
