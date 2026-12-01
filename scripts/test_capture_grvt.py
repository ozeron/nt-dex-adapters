"""Synthetic-frame tests for the GRVT capture selector rules and readiness verdict.

The selector rules run the cases in `crates/grvt/test_data/selector-cases.jsonl`, which the adapter's
`sync::Selector` runs too, so the two implementations cannot drift apart.

Run with `python3 -I scripts/test_capture_grvt.py`. The capture module is loaded by path, so the
test needs neither `websockets` nor the network.
"""

import asyncio
import contextlib
import importlib.util
import io
import json
import pathlib
import sys
import types
import unittest

sys.dont_write_bytecode = True

SPEC = importlib.util.spec_from_file_location(
    "capture_grvt", pathlib.Path(__file__).resolve().with_name("capture_grvt.py"))
capture = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(capture)
CASES = pathlib.Path(__file__).resolve().parent.parent / "crates/grvt/test_data/selector-cases.jsonl"
STEPS = {capture.SNAPSHOT, capture.COMPLETE, capture.DELIVER, capture.SKIP, capture.GAP}


class Clock:
    def __init__(self):
        self.now = 0.0

    def __call__(self):
        return self.now


def reply(ident, stream, subs, latest, snapshots):
    return json.dumps(dict(jsonrpc="2.0", id=ident, method="subscribe", result=dict(
        stream=stream, subs=subs, unsubs=[], num_snapshots=snapshots,
        latest_sequence_number=[str(value) for value in latest])))


def feed(stream, selector, seq, prev):
    return json.dumps(dict(stream=stream, selector=selector, sequence_number=str(seq),
                           prev_sequence_number=str(prev), feed={}))


def opened(symbols, clock):
    tracker = capture.Tracker(symbols, clock)
    tracker.connect()
    requests = [json.loads(tracker.request(stream, [f"{s}@{rate}" for s in symbols]))
                for stream, rate in capture.STREAMS]
    return tracker, {request["params"]["stream"]: request["id"] for request in requests}


class SelectorRules(unittest.TestCase):
    def test_shared_cases_match_the_adapter_selector(self):
        lines = CASES.read_text().splitlines()
        self.assertTrue(lines)
        for line in lines:
            case = json.loads(line)
            selector = capture.Selector()
            for index, op in enumerate(case["ops"]):
                where = f"{case['case']}: op {index} {op}"
                match op:
                    case ["requested", request]:
                        selector.requested(request)
                    case ["acknowledged", request, latest, snapshots, expected]:
                        self.assertEqual(selector.acknowledged(request, latest, snapshots), expected, where)
                    case ["step", sequence, prev, expected]:
                        self.assertIn(expected, STEPS, where)
                        self.assertEqual(selector.step(sequence, prev), expected, where)
                    case _:
                        self.fail(f"unknown op: {where}")

    def test_zero_declared_snapshots_accepts_the_first_delta(self):
        clock = Clock()
        tracker, ids = opened(["ETH_USDT_Perp"], clock)
        key = ("v1.trade", "ETH_USDT_Perp@500")
        rows, _ = tracker.receive(reply(ids["v1.trade"], "v1.trade", [key[1]], [10], [0]))
        self.assertEqual(rows, [])
        self.assertTrue(tracker.coverage[key]["ready"])
        rows, resubscribe = tracker.receive(feed(*key, 11, 10))
        self.assertEqual((rows, resubscribe), ([], []))

    def test_waits_for_every_declared_snapshot(self):
        tracker, ids = opened(["ETH_USDT_Perp"], Clock())
        key = ("v1.trade", "ETH_USDT_Perp@500")
        tracker.receive(reply(ids["v1.trade"], "v1.trade", [key[1]], [10], [500]))
        tracker.receive(feed(*key, 0, 0))
        self.assertFalse(tracker.coverage[key]["ready"])
        rows, resubscribe = tracker.receive(feed(*key, 11, 10))
        self.assertEqual(resubscribe, [key])
        self.assertEqual(rows[0][0], "gap")

    def test_reply_to_a_retired_request_does_not_arm(self):
        tracker, ids = opened(["ETH_USDT_Perp"], Clock())
        key = ("v1.book.d", "ETH_USDT_Perp@100")
        message = json.loads(tracker.request(key[0], [key[1]]))
        rows = tracker.receive(reply(ids["v1.book.d"], key[0], [key[1]], [10], [1]))[0]
        self.assertEqual(rows[0][0], "stale_reply")
        self.assertFalse(tracker.coverage[key]["acknowledged"])
        tracker.receive(reply(message["id"], key[0], [key[1]], [10], [1]))
        self.assertTrue(tracker.coverage[key]["acknowledged"])


class Verdict(unittest.TestCase):
    def ready_all(self, tracker, ids, symbols):
        for stream, rate in capture.STREAMS:
            subs = [f"{s}@{rate}" for s in symbols]
            tracker.receive(reply(ids[stream], stream, subs, [10] * len(subs), [1] * len(subs)))
            for sub in subs:
                tracker.receive(feed(stream, sub, 0, 0))

    def test_one_frame_is_not_a_complete_capture(self):
        tracker, ids = opened(["BTC_USDT_Perp", "ETH_USDT_Perp"], Clock())
        tracker.receive(reply(ids["v1.mini.d"], "v1.mini.d", ["BTC_USDT_Perp@0"], [10], [1]))
        tracker.receive(feed("v1.mini.d", "BTC_USDT_Perp@0", 0, 0))
        reason, selectors = tracker.finish()
        self.assertTrue(reason.startswith("incomplete"), reason)
        self.assertIn("v1.book.d ETH_USDT_Perp@100", reason)
        self.assertTrue(selectors["v1.mini.d BTC_USDT_Perp@0"]["ready"])

    def test_every_ready_selector_completes(self):
        clock = Clock()
        symbols = ["BTC_USDT_Perp", "ETH_USDT_Perp"]
        tracker, ids = opened(symbols, clock)
        self.ready_all(tracker, ids, symbols)
        clock.now = 60.0
        reason, selectors = tracker.finish()
        self.assertEqual(reason, "deadline")
        self.assertEqual(selectors["v1.trade ETH_USDT_Perp@500"]["ready_seconds"], 60.0)

    def test_coverage_lost_before_the_deadline_is_incomplete(self):
        symbols = ["BTC_USDT_Perp"]
        tracker, ids = opened(symbols, Clock())
        self.ready_all(tracker, ids, symbols)
        key = ("v1.book.d", "BTC_USDT_Perp@100")
        tracker.receive(feed(*key, 20, 15))
        reason, _ = tracker.finish()
        self.assertIn("not ready at the end: v1.book.d BTC_USDT_Perp@100", reason)
        tracker.connect()
        reason, _ = tracker.finish()
        self.assertIn("v1.trade BTC_USDT_Perp@500", reason)

    def test_repeated_gaps_reconnect(self):
        tracker, ids = opened(["BTC_USDT_Perp"], Clock())
        key = ("v1.book.d", "BTC_USDT_Perp@100")
        tracker.receive(reply(ids[key[0]], key[0], [key[1]], [10], [1]))
        for _ in range(3):
            tracker.receive(feed(*key, 0, 0))
            tracker.receive(feed(*key, 0, 0))
            message = json.loads(tracker.request(key[0], [key[1]]))
            tracker.receive(reply(message["id"], key[0], [key[1]], [10], [1]))
        tracker.receive(feed(*key, 0, 0))
        with self.assertRaises(ValueError):
            tracker.receive(feed(*key, 0, 0))


class FakeSocket:
    """Answers each subscribe with one declared snapshot per selector, then stays quiet."""

    def __init__(self):
        self.frames = asyncio.Queue()

    async def send(self, message):
        request = json.loads(message)
        stream, subs = request["params"]["stream"], request["params"]["selectors"]
        await self.frames.put(reply(request["id"], stream, subs, [10] * len(subs), [1] * len(subs)))
        for sub in subs:
            await self.frames.put(feed(stream, sub, 0, 0))

    async def recv(self):
        return await self.frames.get()


@contextlib.contextmanager
def fake_websockets():
    @contextlib.asynccontextmanager
    async def connect(*_args, **_kwargs):
        yield FakeSocket()

    modules = {name: types.ModuleType(name) for name in
               ("websockets", "websockets.asyncio", "websockets.asyncio.client", "websockets.exceptions")}
    modules["websockets.asyncio.client"].connect = connect
    modules["websockets.exceptions"].WebSocketException = type("WebSocketException", (Exception,), {})
    saved = {name: sys.modules.get(name) for name in modules}
    sys.modules.update(modules)
    try:
        yield
    finally:
        for name, module in saved.items():
            if module is None:
                sys.modules.pop(name, None)
            else:
                sys.modules[name] = module


class Run(unittest.TestCase):
    def setUp(self):
        self.saved = capture.rest, capture.RETRY_SECONDS
        capture.RETRY_SECONDS = 0

    def tearDown(self):
        capture.rest, capture.RETRY_SECONDS = self.saved

    def capture(self, seconds, stopped=lambda: None, cancel_after=None):
        archive = io.StringIO()
        args = types.SimpleNamespace(symbol=["BTC_USDT_Perp"], seconds=seconds)

        async def main():
            task = asyncio.create_task(capture.run(args, archive, stopped))
            if cancel_after is not None:
                await asyncio.sleep(cancel_after)
                task.cancel()
            return await task

        with fake_websockets():
            try:
                reason = asyncio.run(main())
            except asyncio.CancelledError:
                reason = None
        return reason, [json.loads(line) for line in archive.getvalue().splitlines()]

    def test_a_failed_rest_request_is_retried_and_the_run_completes(self):
        calls = []

        def rest(path, body):
            calls.append(path)
            if len(calls) == 1:
                raise OSError("transient")
            return '{"result":[]}'
        capture.rest = rest
        reason, rows = self.capture(1)
        self.assertEqual(reason, "deadline")
        self.assertEqual(calls, ["all_instruments", "all_instruments"])
        kinds = [(row["kind"], row["source"], row["connection"]) for row in rows[:4]]
        self.assertEqual(kinds, [("meta", "session_start", None), ("meta", "interruption", None),
                                 ("rest", capture.REST_URL + "all_instruments", None),
                                 ("meta", "ws_open", 1)])
        self.assertEqual(sum(row["kind"] == "rest" for row in rows), 1)
        self.assertTrue(all(row["connection"] == 1 for row in rows if row.get("sent")))
        end = json.loads(rows[-1]["raw"])
        self.assertEqual((rows[-1]["source"], end["reason"], end["interruptions"]), ("session_end", "deadline", 1))

    def test_a_stop_names_the_signal_in_session_end(self):
        capture.rest = lambda path, body: '{"result":[]}'
        reason, rows = self.capture(60, stopped=lambda: "SIGTERM", cancel_after=0.2)
        self.assertIsNone(reason)
        end = json.loads(rows[-1]["raw"])
        self.assertEqual((rows[-1]["source"], end["reason"]), ("session_end", "SIGTERM"))


if __name__ == "__main__":
    unittest.main()
