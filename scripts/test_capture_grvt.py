"""Synthetic-frame tests for the GRVT capture selector rules and readiness verdict.

Run with `python3 -I scripts/test_capture_grvt.py`. The capture module is loaded by path, so the
test needs neither `websockets` nor the network.
"""

import importlib.util
import json
import pathlib
import sys
import unittest

sys.dont_write_bytecode = True

SPEC = importlib.util.spec_from_file_location(
    "capture_grvt", pathlib.Path(__file__).resolve().with_name("capture_grvt.py"))
capture = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(capture)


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
    def test_matches_the_adapter_selector(self):
        selector = capture.Selector()
        self.assertEqual(selector.step(500, 400), capture.SKIP)
        selector.requested(1)
        self.assertFalse(selector.acknowledged(2, 1_000, 1))
        self.assertTrue(selector.acknowledged(1, 1_000, 1))
        self.assertFalse(selector.acknowledged(1, 2_000, 1))
        self.assertEqual(selector.step(990, 980), capture.SKIP)
        self.assertEqual(selector.step(1_100, 1_000), capture.GAP)
        selector.requested(2)
        selector.acknowledged(2, 1_000, 1)
        self.assertEqual(selector.step(0, 0), capture.COMPLETE)
        self.assertEqual(selector.step(0, 0), capture.GAP)
        selector.requested(3)
        selector.acknowledged(3, 1_000, 1)
        selector.step(0, 0)
        self.assertEqual(selector.step(1_100, 950), capture.DELIVER)
        self.assertEqual(selector.step(1_200, 1_100), capture.DELIVER)
        self.assertEqual(selector.step(1_150, 1_100), capture.SKIP)
        self.assertEqual(selector.step(1_400, 1_300), capture.GAP)
        selector.requested(4)
        selector.acknowledged(4, 2_000, 1)
        selector.step(0, 0)
        self.assertEqual(selector.step(2_100, 2_050), capture.GAP)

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


if __name__ == "__main__":
    unittest.main()
