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
        meta = '{"data":{"universe":[{"index":1,"baseCurrency":"BTC"}]}}'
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
        self.assertTrue(any(r["channel"] == "interruption" and r["source"].endswith("/info") for r in rows))
