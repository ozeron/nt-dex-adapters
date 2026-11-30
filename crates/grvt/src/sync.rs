//! Pure GRVT stream continuity rules.
//!
//! - `Selector`: one per `stream`/`selector` subscription, numbered with
//!   `use_global_sequence_number`. The reply's `latest_sequence_number` anchors the snapshot
//!   (sequence 0). The first delta's `prev_sequence_number` must be at or below that anchor, and
//!   every later `prev` must equal the last accepted sequence. A sequence at or below the last one
//!   is a duplicate. Anything else is a gap, and the caller resubscribes that selector only.
//!   Frames that arrive between a resubscribe request and its reply belong to the old
//!   subscription and are skipped.
//! - Global numbers are exchange event numbers, so a snapshot anchor and its deltas order one
//!   instrument across resubscriptions and reconnects without an offset.
//! - `TradeWatermark`: trade ids rise monotonically (`execution-fill`). The first subscription
//!   seeds the watermark from the historical snapshot without publishing it; a resubscription
//!   publishes snapshot trades above the watermark, filling the outage.

use crate::parse::TradeKey;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Step {
    Snapshot,
    Deliver,
    Skip,
    Gap,
}

#[derive(Debug, Default)]
pub(crate) struct Selector {
    latest: Option<u64>,
    last: Option<u64>,
    snapshot: bool,
}

impl Selector {
    pub(crate) fn acknowledged(&mut self, latest: u64) {
        *self = Self {
            latest: Some(latest),
            ..Self::default()
        };
    }

    pub(crate) fn resubscribing(&mut self) {
        *self = Self::default();
    }

    pub(crate) fn anchor(&self) -> Option<u64> {
        self.latest
    }

    pub(crate) fn step(&mut self, sequence: u64, prev: u64) -> Step {
        let Some(latest) = self.latest else {
            return Step::Skip;
        };
        if sequence == 0 {
            if self.last.is_some() {
                return Step::Gap;
            }
            self.snapshot = true;
            return Step::Snapshot;
        }
        let last = self.last.unwrap_or(latest);
        if sequence <= last {
            return Step::Skip;
        }
        let chained = match self.last {
            None => prev <= latest,
            Some(last) => prev == last,
        };
        if !self.snapshot || !chained {
            return Step::Gap;
        }
        self.last = Some(sequence);
        Step::Deliver
    }
}

#[derive(Debug, Default)]
pub(crate) struct TradeWatermark {
    last: Option<TradeKey>,
    recovering: bool,
}

impl TradeWatermark {
    pub(crate) fn resubscribed(&mut self) {
        self.recovering = true;
    }

    pub(crate) fn snapshot(&mut self, key: TradeKey) -> bool {
        let publish = self.recovering && self.last.is_none_or(|last| key > last);
        self.raise(key);
        publish
    }

    pub(crate) fn live(&mut self, key: TradeKey) -> bool {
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
        assert_eq!(selector.step(500, 400), Step::Skip, "before the reply");
        selector.acknowledged(1_000);
        assert_eq!(selector.anchor(), Some(1_000));
        assert_eq!(selector.step(990, 980), Step::Skip, "old subscription");
        assert_eq!(
            selector.step(1_100, 1_000),
            Step::Gap,
            "delta before snapshot"
        );
        selector.acknowledged(1_000);
        assert_eq!(selector.step(0, 0), Step::Snapshot);
        assert_eq!(
            selector.step(1_100, 950),
            Step::Deliver,
            "first prev may be lower"
        );
        assert_eq!(selector.step(1_200, 1_100), Step::Deliver);
        assert_eq!(selector.step(1_200, 1_100), Step::Skip);
        assert_eq!(selector.step(1_150, 1_100), Step::Skip);
        assert_eq!(selector.step(1_400, 1_300), Step::Gap);
        selector.acknowledged(2_000);
        assert_eq!(selector.step(0, 0), Step::Snapshot);
        assert_eq!(
            selector.step(2_100, 2_050),
            Step::Gap,
            "first prev above anchor"
        );
        selector.resubscribing();
        assert_eq!(selector.step(2_200, 2_100), Step::Skip);
    }

    #[test]
    fn first_snapshot_seeds_and_reconnect_snapshot_recovers() {
        let mut trades = TradeWatermark::default();
        assert!(!trades.snapshot((10, 1)));
        assert!(!trades.snapshot((11, 1)));
        assert!(trades.live((12, 1)));
        assert!(!trades.live((12, 1)));
        trades.resubscribed();
        assert!(!trades.snapshot((11, 1)));
        assert!(!trades.snapshot((12, 1)));
        assert!(trades.snapshot((12, 2)));
        assert!(trades.snapshot((13, 1)));
        assert!(!trades.live((13, 1)));
        assert!(trades.live((14, 1)));
    }
}

#[cfg(test)]
mod captured {
    use anyhow::Context;
    use serde_json::Value;

    use super::{Selector, Step, TradeWatermark};
    use crate::parse::{Frame, frame, trade_key};

    fn rows(text: &str) -> anyhow::Result<Vec<(u64, bool, String)>> {
        text.lines()
            .map(|line| {
                let row: Value = serde_json::from_str(line)?;
                Ok((
                    row.get("connection")
                        .and_then(Value::as_u64)
                        .context("connection")?,
                    row.get("sent").and_then(Value::as_bool).unwrap_or(false),
                    row.get("raw")
                        .and_then(Value::as_str)
                        .context("raw")?
                        .to_owned(),
                ))
            })
            .collect()
    }

    #[test]
    fn captured_resubscribe_and_reconnect_keep_book_sequences_increasing() -> anyhow::Result<()> {
        let mut selector = Selector::default();
        let mut connection = 0;
        let mut catalog = Vec::new();
        let mut steps = Vec::new();
        for (conn, sent, raw) in rows(include_str!("../test_data/resync-ETH.jsonl"))? {
            if conn != connection {
                connection = conn;
                selector = Selector::default();
            }
            if sent {
                if raw.contains("v1.book.d") {
                    selector.resubscribing();
                }
                continue;
            }
            match frame(&raw)? {
                Frame::Subscribed(result) if result.stream == "v1.book.d" => {
                    let (_, latest, _) = *result.anchors()?.first().context("anchor")?;
                    selector.acknowledged(latest);
                }
                Frame::Feed {
                    stream: crate::parse::Stream::Book,
                    sequence,
                    prev,
                    ..
                } => {
                    let step = selector.step(sequence, prev);
                    steps.push(step);
                    match step {
                        Step::Snapshot => catalog.push(selector.anchor().context("anchor")?),
                        Step::Deliver => catalog.push(sequence),
                        Step::Skip => {}
                        Step::Gap => anyhow::bail!("unexpected gap at {sequence}"),
                    }
                }
                _ => {}
            }
        }
        assert_eq!(connection, 2);
        assert_eq!(
            steps.iter().filter(|step| **step == Step::Snapshot).count(),
            3
        );
        assert!(
            steps.contains(&Step::Skip),
            "old subscription frames after the resubscribe request"
        );
        assert!(catalog.windows(2).all(|pair| pair[0] <= pair[1]));
        Ok(())
    }

    #[test]
    fn captured_reconnect_replays_seen_trades_once() -> anyhow::Result<()> {
        let mut trades = TradeWatermark::default();
        let mut connection = 0;
        let mut published = 0;
        for (conn, _, raw) in rows(include_str!("../test_data/reconnect-ETH.jsonl"))? {
            if conn != connection {
                connection = conn;
                if conn > 1 {
                    trades.resubscribed();
                }
            }
            let raw: Value = serde_json::from_str(&raw)?;
            if raw.get("stream").and_then(Value::as_str) == Some("v1.trade") {
                let id = raw
                    .pointer("/feed/trade_id")
                    .and_then(Value::as_str)
                    .context("id")?;
                if trades.snapshot(trade_key(id)?) {
                    published += 1;
                }
            }
        }
        assert_eq!(connection, 2);
        assert_eq!(published, 0, "replayed snapshot trades must not republish");
        Ok(())
    }
}
