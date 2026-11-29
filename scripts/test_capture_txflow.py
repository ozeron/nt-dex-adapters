"""Offline regressions for the public TxFlow archive."""

import asyncio
import io
import json
import unittest
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import patch

import capture_txflow as capture


@asynccontextmanager
async def idle_socket(*args, **kwargs):
    class Socket:
        async def send(self, text):
            pass

        async def __aiter__(self):
            await asyncio.Future()
            yield

    yield Socket()


class CaptureTests(unittest.IsolatedAsyncioTestCase):
    async def test_rest_timeout_does_not_finish_capture(self):
        meta = '{ "data": { "universe":[{"index":1,"baseCurrency":"BTC"}] } }'
        requests = []

        def post(body):
            requests.append(body["type"])
            if body["type"] == "perpMeta":
                return meta
            if body["type"] == "l2Book":
                raise TimeoutError("read timed out")
            return "{}"

        archive = io.StringIO()
        with patch.object(capture, "post_info", post), patch.object(capture, "connect", idle_socket):
            await capture.run(SimpleNamespace(coin=["1"], seconds=0.1), archive)
        self.assertIn("marketTicker", requests)
        rows = [json.loads(line) for line in archive.getvalue().splitlines()]
        self.assertEqual(rows[0]["raw"], meta)
        self.assertTrue(any(r["channel"] == "interruption" and r["source"].endswith("/info") for r in rows))

    async def test_api_stream_reconnects_after_a_clean_close(self):
        meta = '{"data":{"universe":[{"index":1,"baseCurrency":"BTC"}]}}'
        calls = []

        @asynccontextmanager
        async def connect(url, **kwargs):
            if not url.endswith("/api-ws"):
                async with idle_socket() as socket:
                    yield socket
                return
            calls.append(url)

            class Socket:
                async def send(self, text):
                    pass

                async def __aiter__(self):
                    yield '{"channel":"ticker","data":{}}'

            yield Socket()

        archive = io.StringIO()
        with patch.object(capture, "post_info", return_value=meta), patch.object(capture, "connect", connect):
            await capture.run(SimpleNamespace(coin=["1"], seconds=1.2), archive)
        self.assertGreaterEqual(len(calls), 2)
        rows = [json.loads(line) for line in archive.getvalue().splitlines()]
        self.assertEqual([r["connection"] for r in rows if r["channel"] == "ticker"][:2], [0, 1])
