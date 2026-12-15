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
//! - `TradeWatermark`: trade ids rise monotonically (`execution-fill`). It remembers when trades
//!   were first requested. Snapshot trades are offered in order and published once the snapshot
//!   completes. Before the first complete snapshot only trades at or after that time are published,
//!   so pre-subscription history never is; afterwards every trade above the highest id seen is,
//!   which fills an outage. A completed snapshot that does not reach back to its anchor (the
//!   highest id seen when it was requested, or the first request time before any) leaves a hole,
//!   returned as a `TradeHole` for the caller to fill from `trade_history`. The caller only offers
//!   trades that passed validation, so a rejected payload never moves the watermark. Times come
//!   from the venue's `event_time` and the local clock, so clock skew can shift the pre-subscription
//!   boundary by that skew.

use nautilus_core::UnixNanos;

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

    pub(crate) fn awaiting(&self) -> bool {
        self.latest.is_none() || self.snapshots_left > 0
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
pub(crate) struct TradeHole {
    pub after: Option<TradeKey>,
    pub from: UnixNanos,
    pub before: (TradeKey, UnixNanos),
}

impl TradeHole {
    pub(crate) fn contains(&self, key: TradeKey, time: UnixNanos) -> bool {
        self.after.is_none_or(|after| key > after) && key < self.before.0 && time >= self.from
    }
}

#[derive(Clone, Debug, Default)]
pub(crate) struct TradeWatermark {
    since: Option<UnixNanos>,
    last: Option<(TradeKey, UnixNanos)>,
    established: bool,
    anchor: Option<(Option<TradeKey>, UnixNanos)>,
    covered: bool,
    first: Option<(TradeKey, UnixNanos)>,
}

impl TradeWatermark {
    pub(crate) fn subscribed(&mut self, at: UnixNanos) {
        let since = *self.since.get_or_insert(at);
        self.anchor = Some(match self.last.filter(|_| self.established) {
            Some((key, time)) => (Some(key), time),
            None => (None, since),
        });
        self.covered = false;
        self.first = None;
    }

    pub(crate) fn offer(&mut self, key: TradeKey, time: UnixNanos) -> bool {
        self.first.get_or_insert((key, time));
        self.covered |= match self.anchor {
            Some((Some(anchor), _)) => key <= anchor,
            Some((None, since)) => time < since,
            None => true,
        };
        let fresh = self.last.is_none_or(|(last, _)| key > last)
            && (self.established || self.since.is_none_or(|since| time >= since));
        if self.last.is_none_or(|(last, _)| key > last) {
            self.last = Some((key, time));
        }
        fresh
    }

    pub(crate) fn complete(&mut self) -> Option<TradeHole> {
        self.established = true;
        let first = self.first.take();
        let covered = std::mem::replace(&mut self.covered, true);
        let (after, from) = self.anchor.take()?;
        let before = first.filter(|_| !covered)?;
        Some(TradeHole {
            after,
            from,
            before,
        })
    }

    pub(crate) fn live(&mut self, key: TradeKey, time: UnixNanos) -> bool {
        if !self.established {
            self.complete();
        }
        self.offer(key, time)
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

    const SUBSCRIBED: u64 = 1_000;

    fn at(time: u64) -> UnixNanos {
        UnixNanos::from(time)
    }

    #[test]
    fn first_snapshot_publishes_only_trades_after_the_request() {
        let mut trades = TradeWatermark::default();
        trades.subscribed(at(SUBSCRIBED));
        assert!(!trades.offer((10, 1), at(900)), "history");
        assert!(trades.offer((11, 1), at(1_100)), "after the request");
        assert_eq!(trades.complete(), None, "the snapshot reaches back");
        assert!(trades.live((12, 1), at(1_200)));
        assert!(!trades.live((12, 1), at(1_200)), "duplicate");
    }

    #[test]
    fn recovery_publishes_above_the_watermark_once() {
        let mut trades = TradeWatermark::default();
        trades.subscribed(at(SUBSCRIBED));
        trades.offer((10, 1), at(900));
        assert_eq!(trades.complete(), None);
        trades.subscribed(at(2_000));
        assert!(!trades.offer((10, 1), at(900)));
        assert!(trades.offer((11, 1), at(1_500)));
        assert!(trades.offer((11, 2), at(1_500)));
        assert_eq!(trades.complete(), None);
        assert!(!trades.live((11, 2), at(1_500)));
        assert!(trades.live((12, 1), at(2_100)));
    }

    #[test]
    fn recovery_without_overlap_returns_the_hole() {
        let mut trades = TradeWatermark::default();
        trades.subscribed(at(SUBSCRIBED));
        trades.offer((10, 1), at(900));
        trades.complete();
        trades.subscribed(at(5_000));
        assert!(trades.offer((20, 1), at(4_000)));
        assert!(trades.offer((21, 1), at(4_100)));
        let hole = trades.complete().expect("hole");
        assert_eq!(
            hole,
            TradeHole {
                after: Some((10, 1)),
                from: at(900),
                before: ((20, 1), at(4_000))
            }
        );
        assert!(hole.contains((15, 1), at(2_000)));
        assert!(!hole.contains((10, 1), at(900)) && !hole.contains((20, 1), at(4_000)));
    }

    #[test]
    fn interrupted_first_snapshot_keeps_its_boundary_and_returns_the_hole() {
        let mut trades = TradeWatermark::default();
        trades.subscribed(at(SUBSCRIBED));
        assert!(!trades.offer((5, 1), at(900)));
        assert!(trades.offer((6, 1), at(1_100)));
        trades.subscribed(at(3_000));
        assert!(!trades.offer((6, 1), at(1_100)), "already offered");
        assert!(trades.offer((9, 1), at(2_500)));
        let hole = trades.complete().expect("hole");
        assert_eq!(
            hole,
            TradeHole {
                after: None,
                from: at(SUBSCRIBED),
                before: ((6, 1), at(1_100))
            }
        );
        assert!(!trades.live((9, 1), at(2_500)));
        assert!(trades.live((10, 1), at(3_100)));
    }

    #[test]
    fn empty_snapshots_leave_no_hole() {
        let mut trades = TradeWatermark::default();
        trades.subscribed(at(SUBSCRIBED));
        assert_eq!(trades.complete(), None);
        assert!(trades.live((1, 1), at(1_100)));
        trades.subscribed(at(2_000));
        assert_eq!(trades.complete(), None);
    }
}

#[cfg(test)]
mod shared_cases {
    use anyhow::Context;
    use serde_json::Value;

    use super::{Selector, Step};

    fn number(op: &[Value], index: usize) -> anyhow::Result<u64> {
        op.get(index)
            .and_then(Value::as_u64)
            .with_context(|| format!("op {op:?} argument {index}"))
    }

    #[test]
    fn selector_matches_the_cases_shared_with_the_capture_script() -> anyhow::Result<()> {
        let mut ops = 0;
        for line in include_str!("../test_data/selector-cases.jsonl").lines() {
            let case: Value = serde_json::from_str(line)?;
            let name = case.get("case").and_then(Value::as_str).context("case")?;
            let mut selector = Selector::default();
            for op in case.get("ops").and_then(Value::as_array).context("ops")? {
                let op = op.as_array().context("op")?;
                match op.first().and_then(Value::as_str) {
                    Some("requested") => selector.requested(number(op, 1)?),
                    Some("acknowledged") => {
                        let expected = op.get(4).and_then(Value::as_bool).context("expected")?;
                        let got =
                            selector.acknowledged(number(op, 1)?, number(op, 2)?, number(op, 3)?);
                        anyhow::ensure!(got == expected, "{name}: {op:?} gave {got}");
                    }
                    Some("step") => {
                        let expected = match op.get(3).and_then(Value::as_str) {
                            Some("snapshot") => Step::Snapshot { complete: false },
                            Some("snapshot_complete") => Step::Snapshot { complete: true },
                            Some("deliver") => Step::Deliver,
                            Some("skip") => Step::Skip,
                            Some("gap") => Step::Gap,
                            other => anyhow::bail!("{name}: unknown step {other:?}"),
                        };
                        let got = selector.step(number(op, 1)?, number(op, 2)?);
                        anyhow::ensure!(got == expected, "{name}: {op:?} gave {got:?}");
                    }
                    other => anyhow::bail!("{name}: unknown op {other:?}"),
                }
                ops += 1;
            }
        }
        anyhow::ensure!(ops > 50, "only {ops} shared selector ops");
        Ok(())
    }
}

#[cfg(test)]
mod captured {
    use anyhow::Context;
    use serde_json::Value;

    use nautilus_core::UnixNanos;

    use super::{Selector, Step, TradeWatermark};
    use crate::parse::{Frame, Stream, TradeKey, frame, trade_key};

    fn trade_frame(
        connection: u64,
        row: &Value,
        feed: &str,
    ) -> anyhow::Result<(u64, TradeKey, u64, u64)> {
        let trade: Value = serde_json::from_str(feed)?;
        let id = trade
            .get("trade_id")
            .and_then(Value::as_str)
            .context("trade id")?;
        let time = trade
            .get("event_time")
            .and_then(Value::as_str)
            .context("event time")?
            .parse::<u64>()?;
        let received = row
            .get("ts_recv_ns")
            .and_then(Value::as_u64)
            .context("receive time")?;
        Ok((connection, trade_key(id)?, time, received))
    }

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
                if request.pointer("/params/stream").and_then(Value::as_str) == Some("v1.book.d") {
                    book.requested(id);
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
                } => trade_frames.push(trade_frame(connection, &row, feed)?),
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
            let frames: Vec<_> = trade_frames.iter().filter(|f| f.0 == conn).collect();
            assert_eq!(frames.len(), 3);
            let requested = frames.first().map(|f| f.3).context("frames")?;
            trades.subscribed(UnixNanos::from(requested));
            for &&(_, key, time, _) in &frames {
                if trades.offer(key, UnixNanos::from(time)) {
                    published += 1;
                }
            }
            assert_eq!(trades.complete(), None, "connection {conn} left a hole");
        }
        assert_eq!(published, 0, "the reconnect snapshot replays seen trades");
        Ok(())
    }
}
