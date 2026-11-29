//! Pure GRVT stream continuity rules.
//!
//! - `Selector`: per connection and `stream`/`selector`. Snapshots carry sequence 0; the first
//!   delta must equal the acknowledged `first_sequence_number` and each later delta adds one.
//!   A lower number is a duplicate and is ignored; a higher one is a gap and fails the socket.
//! - `BookSequence`: gateway sequences only order one connection, so the catalog sequence adds an
//!   offset at each snapshot to stay strictly increasing per instrument across reconnects.
//! - `TradeWatermark`: trade ids rise monotonically (`execution-fill`). The first subscription
//!   seeds the watermark from the historical snapshot without publishing it; a resubscription
//!   after a reconnect publishes snapshot trades above the watermark, filling the outage.

use anyhow::Context;

use crate::parse::TradeKey;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Step {
    Snapshot,
    Deliver,
    Duplicate,
}

#[derive(Debug, Default)]
pub(crate) struct Selector {
    next: Option<u64>,
    snapshot: bool,
}

impl Selector {
    pub(crate) fn acknowledged(&mut self, first: u64) {
        self.next = Some(first);
    }

    pub(crate) fn first(&self) -> Option<u64> {
        self.next
    }

    pub(crate) fn step(&mut self, sequence: u64) -> anyhow::Result<Step> {
        if sequence == 0 {
            self.snapshot = true;
            return Ok(Step::Snapshot);
        }
        let next = self
            .next
            .context("GRVT delta before subscribe acknowledgement")?;
        anyhow::ensure!(self.snapshot, "GRVT delta {sequence} before its snapshot");
        if sequence < next {
            return Ok(Step::Duplicate);
        }
        anyhow::ensure!(
            sequence == next,
            "GRVT sequence gap: expected {next}, received {sequence}"
        );
        self.next = next.checked_add(1);
        Ok(Step::Deliver)
    }
}

#[derive(Debug, Default)]
pub(crate) struct BookSequence {
    offset: u64,
    last: Option<u64>,
}

impl BookSequence {
    pub(crate) fn snapshot(&mut self, venue: u64) -> anyhow::Result<u64> {
        if let Some(last) = self.last
            && venue
                .checked_add(self.offset)
                .is_none_or(|mapped| mapped <= last)
        {
            self.offset = last
                .checked_add(1)
                .and_then(|floor| floor.checked_sub(venue))
                .context("GRVT book sequence overflow")?;
        }
        self.delta(venue)
    }

    pub(crate) fn delta(&mut self, venue: u64) -> anyhow::Result<u64> {
        let mapped = venue
            .checked_add(self.offset)
            .context("GRVT book sequence overflow")?;
        self.last = Some(mapped);
        Ok(mapped)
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
    fn selector_orders_snapshot_deltas_duplicates_and_gaps() -> anyhow::Result<()> {
        let mut selector = Selector::default();
        assert!(selector.step(5).is_err());
        selector.acknowledged(10);
        assert!(selector.step(10).is_err(), "delta before snapshot");
        assert_eq!(selector.step(0)?, Step::Snapshot);
        assert_eq!(selector.step(10)?, Step::Deliver);
        assert_eq!(selector.step(11)?, Step::Deliver);
        assert_eq!(selector.step(11)?, Step::Duplicate);
        assert_eq!(selector.step(9)?, Step::Duplicate);
        assert!(selector.step(13).is_err());
        Ok(())
    }

    #[test]
    fn book_sequence_stays_increasing_across_lower_gateway_counters() -> anyhow::Result<()> {
        let mut book = BookSequence::default();
        assert_eq!(book.snapshot(1_000)?, 1_000);
        assert_eq!(book.delta(1_001)?, 1_001);
        let restarted = book.snapshot(40)?;
        assert_eq!(restarted, 1_002);
        assert_eq!(book.delta(41)?, 1_003);
        assert_eq!(book.snapshot(5_000)?, 5_962);
        Ok(())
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

    use super::{BookSequence, TradeWatermark};
    use crate::parse::trade_key;

    #[test]
    fn captured_reconnect_replays_seen_trades_and_rebases_book() -> anyhow::Result<()> {
        let mut trades = TradeWatermark::default();
        let mut book = BookSequence::default();
        let mut connection = 0;
        let mut published = 0;
        let mut book_sequences = Vec::new();
        let mut first = 0;
        for line in include_str!("../test_data/reconnect-ETH.jsonl").lines() {
            let row: Value = serde_json::from_str(line)?;
            let conn = row
                .get("connection")
                .and_then(Value::as_u64)
                .context("connection")?;
            if conn != connection {
                connection = conn;
                if conn > 1 {
                    trades.resubscribed();
                }
            }
            let raw: Value =
                serde_json::from_str(row.get("raw").and_then(Value::as_str).context("raw")?)?;
            if let Some(result) = raw.get("result") {
                if result.get("stream").and_then(Value::as_str) == Some("v1.book.d") {
                    first = result
                        .pointer("/first_sequence_number/0")
                        .and_then(Value::as_str)
                        .context("first")?
                        .parse()?;
                }
                continue;
            }
            let sequence: u64 = raw
                .get("sequence_number")
                .and_then(Value::as_str)
                .context("sequence")?
                .parse()?;
            match raw.get("stream").and_then(Value::as_str) {
                Some("v1.book.d") if sequence == 0 => {
                    book_sequences.push(book.snapshot(first - 1)?);
                }
                Some("v1.book.d") => book_sequences.push(book.delta(sequence)?),
                Some("v1.trade") => {
                    let id = raw
                        .pointer("/feed/trade_id")
                        .and_then(Value::as_str)
                        .context("id")?;
                    if trades.snapshot(trade_key(id)?) {
                        published += 1;
                    }
                }
                _ => {}
            }
        }
        assert_eq!(connection, 2);
        assert_eq!(published, 0, "replayed snapshot trades must not republish");
        assert!(book_sequences.windows(2).all(|pair| pair[0] < pair[1]));
        Ok(())
    }
}
