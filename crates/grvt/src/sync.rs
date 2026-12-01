//! Pure GRVT stream continuity rules.
//!
//! - `Selector`: one per `stream`/`selector` subscription, numbered with
//!   `use_global_sequence_number`. Only the reply to the latest subscribe request (matched by
//!   JSON-RPC id) arms it; replies and frames of a retired request are skipped. The reply's
//!   `latest_sequence_number` anchors the snapshot and `num_snapshots` declares how many sequence-0
//!   frames follow (zero completes the snapshot at once). The first delta's
//!   `prev_sequence_number` must be at or below the anchor, and every later `prev` must equal the
//!   last accepted sequence. A sequence at or below the last one is a duplicate. A delta before the
//!   declared snapshot is complete, an extra snapshot frame or a broken chain is a gap, and the
//!   caller resubscribes that selector only.
//! - Global numbers are exchange event numbers, so a snapshot anchor and its deltas order one
//!   instrument across resubscriptions and reconnects without an offset.
//! - `TradeWatermark`: trade ids rise monotonically (`execution-fill`). The first subscription's
//!   complete snapshot establishes the watermark without publishing anything. Each later
//!   subscription's snapshot publishes trades above it, which fills an outage. A snapshot cut off
//!   before it completes does not establish the watermark; the next complete one seeds it instead,
//!   so pre-subscription history is never published. The caller only offers trades that passed
//!   validation, so a rejected payload never moves the watermark.
//! - Recovery can still leave a hole, which `gap` reports once per snapshot: prints between an
//!   interrupted first snapshot and the complete one that seeds the watermark, or an outage longer
//!   than the snapshot, seen as a recovery snapshot with trades that are all above the watermark.

use crate::parse::TradeKey;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Step {
    Snapshot { complete: bool },
    Deliver,
    Skip,
    Gap,
}

#[derive(Debug, Default)]
pub(crate) struct Selector {
    request: Option<u64>,
    latest: Option<u64>,
    last: Option<u64>,
    snapshots_left: u64,
}

impl Selector {
    pub(crate) fn requested(&mut self, request: u64) {
        *self = Self {
            request: Some(request),
            ..Self::default()
        };
    }

    pub(crate) fn acknowledged(&mut self, request: u64, latest: u64, snapshots: u64) -> bool {
        if self.request != Some(request) || self.latest.is_some() {
            return false;
        }
        self.latest = Some(latest);
        self.snapshots_left = snapshots;
        true
    }

    pub(crate) fn anchor(&self) -> Option<u64> {
        self.latest
    }

    pub(crate) fn step(&mut self, sequence: u64, prev: u64) -> Step {
        let Some(latest) = self.latest else {
            return Step::Skip;
        };
        if sequence == 0 {
            let Some(left) = self.snapshots_left.checked_sub(1) else {
                return Step::Gap;
            };
            self.snapshots_left = left;
            return Step::Snapshot {
                complete: left == 0,
            };
        }
        let floor = self.last.unwrap_or(latest);
        if sequence <= floor {
            return Step::Skip;
        }
        let chained = match self.last {
            None => prev <= latest,
            Some(last) => prev == last,
        };
        if self.snapshots_left > 0 || !chained {
            return Step::Gap;
        }
        self.last = Some(sequence);
        Step::Deliver
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TradeGap {
    InterruptedSeed,
    NoOverlap { after: TradeKey, first: TradeKey },
}

#[derive(Debug, Default)]
pub(crate) struct TradeWatermark {
    last: Option<TradeKey>,
    established: bool,
    seed: Option<TradeKey>,
    interrupted: bool,
    recovery: Option<(TradeKey, Option<TradeKey>, bool)>,
    gap: Option<TradeGap>,
}

impl TradeWatermark {
    pub(crate) fn subscribed(&mut self) {
        self.interrupted |= !self.established && self.seed.is_some();
        self.seed = None;
        self.recovery = self
            .last
            .filter(|_| self.established)
            .map(|last| (last, None, false));
    }

    pub(crate) fn snapshot(&mut self, key: Option<TradeKey>, complete: bool) -> bool {
        let mut publish = false;
        if let Some(key) = key {
            if self.established {
                if let Some((after, first, overlap)) = &mut self.recovery {
                    *overlap |= key <= *after;
                    first.get_or_insert(key);
                }
                publish = self.last.is_none_or(|last| key > last);
                self.raise(key);
            } else {
                self.seed = Some(self.seed.map_or(key, |seed| seed.max(key)));
            }
        }
        if complete {
            if !self.established {
                self.established = true;
                self.last = self.seed.take();
                if std::mem::take(&mut self.interrupted) {
                    self.gap = Some(TradeGap::InterruptedSeed);
                }
            } else if let Some((after, Some(first), false)) = self.recovery.take() {
                self.gap = Some(TradeGap::NoOverlap { after, first });
            }
            self.recovery = None;
        }
        publish
    }

    pub(crate) fn gap(&mut self) -> Option<TradeGap> {
        self.gap.take()
    }

    pub(crate) fn live(&mut self, key: TradeKey) -> bool {
        self.snapshot(None, true);
        let publish = self.last.is_none_or(|last| key > last);
        self.raise(key);
        publish
    }

    fn raise(&mut self, key: TradeKey) {
        self.last = Some(self.last.map_or(key, |last| last.max(key)));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn selector_follows_the_prev_chain_and_skips_stale_frames() {
        let mut selector = Selector::default();
        assert_eq!(selector.step(500, 400), Step::Skip, "before any request");
        selector.requested(1);
        assert!(
            !selector.acknowledged(2, 1_000, 1),
            "reply to another request"
        );
        assert_eq!(selector.step(500, 400), Step::Skip, "before the reply");
        assert!(selector.acknowledged(1, 1_000, 1));
        assert!(!selector.acknowledged(1, 2_000, 1), "repeated reply");
        assert_eq!(selector.anchor(), Some(1_000));
        assert_eq!(selector.step(990, 980), Step::Skip, "old subscription");
        assert_eq!(
            selector.step(1_100, 1_000),
            Step::Gap,
            "delta before snapshot"
        );
        selector.requested(2);
        assert!(selector.acknowledged(2, 1_000, 1));
        assert_eq!(selector.step(0, 0), Step::Snapshot { complete: true });
        assert_eq!(selector.step(0, 0), Step::Gap, "undeclared snapshot");
        selector.requested(3);
        assert!(selector.acknowledged(3, 1_000, 1));
        assert_eq!(selector.step(0, 0), Step::Snapshot { complete: true });
        assert_eq!(
            selector.step(1_100, 950),
            Step::Deliver,
            "first prev may be lower"
        );
        assert_eq!(selector.step(1_200, 1_100), Step::Deliver);
        assert_eq!(selector.step(1_200, 1_100), Step::Skip);
        assert_eq!(selector.step(1_150, 1_100), Step::Skip);
        assert_eq!(selector.step(1_400, 1_300), Step::Gap);
        selector.requested(4);
        assert!(selector.acknowledged(4, 2_000, 1));
        assert_eq!(selector.step(0, 0), Step::Snapshot { complete: true });
        assert_eq!(
            selector.step(2_100, 2_050),
            Step::Gap,
            "first prev above anchor"
        );
    }

    #[test]
    fn selector_waits_for_every_declared_snapshot_and_accepts_none() {
        let mut selector = Selector::default();
        selector.requested(1);
        assert!(selector.acknowledged(1, 50, 2));
        assert_eq!(selector.step(0, 0), Step::Snapshot { complete: false });
        assert_eq!(
            selector.step(60, 50),
            Step::Gap,
            "delta before the second snapshot"
        );
        selector.requested(2);
        assert!(selector.acknowledged(2, 50, 2));
        assert_eq!(selector.step(0, 0), Step::Snapshot { complete: false });
        assert_eq!(selector.step(0, 0), Step::Snapshot { complete: true });
        assert_eq!(selector.step(60, 50), Step::Deliver);
        selector.requested(3);
        assert!(selector.acknowledged(3, 70, 0));
        assert_eq!(selector.step(80, 70), Step::Deliver, "no snapshot declared");
    }

    #[test]
    fn complete_first_snapshot_seeds_and_later_snapshots_recover() {
        let mut trades = TradeWatermark::default();
        trades.subscribed();
        assert!(!trades.snapshot(Some((10, 1)), false));
        assert!(!trades.snapshot(Some((11, 1)), true));
        assert!(trades.live((12, 1)));
        assert!(!trades.live((12, 1)));
        trades.subscribed();
        assert!(!trades.snapshot(Some((11, 1)), false));
        assert!(!trades.snapshot(Some((12, 1)), false));
        assert!(trades.snapshot(Some((12, 2)), false));
        assert!(trades.snapshot(Some((13, 1)), true));
        assert!(!trades.live((13, 1)));
        assert!(trades.live((14, 1)));
    }

    #[test]
    fn interrupted_first_snapshot_reseeds_instead_of_publishing() {
        let mut trades = TradeWatermark::default();
        trades.subscribed();
        assert!(!trades.snapshot(Some((5, 1)), false));
        trades.subscribed();
        assert!(!trades.snapshot(Some((6, 1)), false));
        assert_eq!(trades.gap(), None);
        assert!(!trades.snapshot(Some((8, 1)), true));
        assert_eq!(trades.gap(), Some(TradeGap::InterruptedSeed));
        assert_eq!(trades.gap(), None, "reported once");
        assert!(!trades.live((8, 1)));
        assert!(trades.live((9, 1)));
    }

    #[test]
    fn recovery_snapshot_without_overlap_reports_a_hole() {
        let mut trades = TradeWatermark::default();
        trades.subscribed();
        assert!(!trades.snapshot(Some((10, 1)), true));
        trades.subscribed();
        assert!(!trades.snapshot(Some((9, 1)), false));
        assert!(trades.snapshot(Some((11, 1)), true));
        assert_eq!(
            trades.gap(),
            None,
            "the snapshot reached back to the watermark"
        );
        trades.subscribed();
        assert!(trades.snapshot(Some((20, 1)), false));
        assert!(trades.snapshot(Some((21, 1)), true));
        assert_eq!(
            trades.gap(),
            Some(TradeGap::NoOverlap {
                after: (11, 1),
                first: (20, 1)
            })
        );
        trades.subscribed();
        assert!(!trades.snapshot(None, true));
        assert_eq!(trades.gap(), None, "an empty snapshot proves nothing");
    }

    #[test]
    fn empty_or_rejected_snapshot_frames_still_complete_the_seed() {
        let mut empty = TradeWatermark::default();
        empty.subscribed();
        assert!(!empty.snapshot(None, true));
        assert!(empty.live((1, 1)));
        let mut rejected = TradeWatermark::default();
        rejected.subscribed();
        assert!(!rejected.snapshot(Some((4, 1)), false));
        assert!(!rejected.snapshot(None, true));
        assert!(!rejected.live((4, 1)));
        assert!(rejected.live((5, 1)));
    }
}

#[cfg(test)]
mod captured {
    use anyhow::Context;
    use serde_json::Value;

    use super::{Selector, Step, TradeWatermark};
    use crate::parse::{Frame, Stream, frame, trade_key};

    #[test]
    fn captured_resubscribe_and_reconnect_keep_books_ordered_and_trades_unique()
    -> anyhow::Result<()> {
        let mut book = Selector::default();
        let mut trades = TradeWatermark::default();
        let mut connection = 0;
        let mut catalog = Vec::new();
        let mut steps = Vec::new();
        let mut published = 0;
        let mut trade_frames = Vec::new();
        for line in include_str!("../test_data/resync-ETH.jsonl").lines() {
            let row: Value = serde_json::from_str(line)?;
            let conn = row
                .get("connection")
                .and_then(Value::as_u64)
                .context("connection")?;
            if conn != connection {
                connection = conn;
                book = Selector::default();
            }
            let raw = row.get("raw").and_then(Value::as_str).context("raw")?;
            if row.get("sent").and_then(Value::as_bool) == Some(true) {
                let request: Value = serde_json::from_str(raw)?;
                let id = request.get("id").and_then(Value::as_u64).context("id")?;
                match request.pointer("/params/stream").and_then(Value::as_str) {
                    Some("v1.book.d") => book.requested(id),
                    Some("v1.trade") => trades.subscribed(),
                    _ => {}
                }
                continue;
            }
            match frame(raw)? {
                Frame::Subscribed {
                    request: Some(id),
                    result,
                } if result.stream == "v1.book.d" => {
                    let (_, latest, snapshots) = *result.anchors()?.first().context("anchor")?;
                    anyhow::ensure!(book.acknowledged(id, latest, snapshots), "reply {id}");
                }
                Frame::Feed {
                    stream: Stream::Book,
                    sequence,
                    prev,
                    ..
                } => {
                    let step = book.step(sequence, prev);
                    steps.push(step);
                    match step {
                        Step::Snapshot { .. } => {
                            catalog.push(book.anchor().context("anchor")?);
                        }
                        Step::Deliver => catalog.push(sequence),
                        Step::Skip => {}
                        Step::Gap => anyhow::bail!("unexpected gap at {sequence}"),
                    }
                }
                Frame::Feed {
                    stream: Stream::Trade,
                    feed,
                    ..
                } => {
                    let trade: Value = serde_json::from_str(feed)?;
                    let id = trade
                        .get("trade_id")
                        .and_then(Value::as_str)
                        .context("trade id")?;
                    trade_frames.push((connection, trade_key(id)?));
                }
                _ => {}
            }
        }
        assert_eq!(connection, 2);
        assert_eq!(
            steps
                .iter()
                .filter(|step| matches!(step, Step::Snapshot { .. }))
                .count(),
            3
        );
        assert!(
            steps.contains(&Step::Skip),
            "old subscription frames after the resubscribe request"
        );
        assert!(catalog.windows(2).all(|pair| pair[0] <= pair[1]));
        for conn in [1, 2] {
            let keys: Vec<_> = trade_frames
                .iter()
                .filter(|(c, _)| *c == conn)
                .map(|(_, key)| *key)
                .collect();
            assert_eq!(keys.len(), 3);
            trades.subscribed();
            for (index, key) in keys.iter().enumerate() {
                if trades.snapshot(Some(*key), index + 1 == keys.len()) {
                    published += 1;
                }
            }
        }
        assert_eq!(published, 0, "the reconnect snapshot replays seen trades");
        Ok(())
    }
}
