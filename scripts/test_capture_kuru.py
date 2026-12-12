"""Regression checks for ID-specific capture epoch recovery."""

import unittest
from capture_kuru import rejected_epoch


class EpochRecovery(unittest.TestCase):
    def test_rejection_retires_only_the_failed_subscription_and_cursor(self):
        key = ("trades@f", "0xmarket")
        other = ("l2Delta@f", "0xother")
        subs = {1: key, 2: other}
        cursors = {key: (15, 20, False), other: (15, 30, False)}
        self.assertEqual(rejected_epoch({"c": "feed_epoch_mismatch", "id": 1}, subs, cursors), key)
        self.assertEqual(subs, {2: other})
        self.assertEqual(cursors, {other: (15, 30, False)})
        self.assertIsNone(rejected_epoch({"c": "feed_epoch_mismatch", "id": 1}, subs, cursors))
        self.assertIsNone(rejected_epoch({"c": "bad_options", "id": 2}, subs, cursors))
        self.assertEqual(subs, {2: other})


if __name__ == "__main__":
    unittest.main()
