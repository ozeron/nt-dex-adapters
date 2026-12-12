//! Pure Kuru sequencing rules: replay-chain continuity, published book sequence numbers and the
//! trade duplicate cache.
//!
//! A replayable stream (`l2Delta`, `trades`) is sparse within its market's sequence domain, so
//! continuity follows each frame's `previousMarketSeq`, never `seq - 1`. After a book snapshot
//! or a replay cursor `R`, the first frame is a bridge: it must have `seq > R` and a predecessor
//! that is absent or at most `R`. Every later frame must name the last accepted sequence exactly.
//! A frame at or below the last accepted sequence is a duplicate. A sequence is only meaningful
//! with its feed epoch, so a frame from another epoch is a gap. A stream subscribed without a
//! cursor accepts its first frame as the anchor.
//!
//! Published book sequence numbers are the venue `marketSeq` plus an offset that only grows: when
//! the epoch changes, the offset jumps past the last published number, so a book's sequence
//! never goes backwards across epochs. Replacing a tentative book with a finalized snapshot
//! can rewind the source sequence in the same epoch; snapshot mapping bumps the offset past
//! the last publication before subsequent deltas continue from the new raw cursor.
//! Detail snapshots and deltas share a cut so an older periodic snapshot cannot undo a delta.

use std::collections::{HashSet, VecDeque};

use crate::parse::TradeKey;

#[derive(Debug, Default)]
pub(crate) struct DetailCursor(Option<(u64, u64)>);

impl DetailCursor {
    pub(crate) fn accept(&mut self, epoch: u64, seq: u64, snapshot: bool) -> bool {
        if let Some((old_epoch, old_seq)) = self.0
            && old_epoch == epoch
            && (seq < old_seq || (!snapshot && seq == old_seq))
        {
            return false;
        }
        self.0 = Some((epoch, seq));
        true
    }
}

pub(crate) const fn restart_on_drop(book: bool, action: u8) -> bool {
    book && action == 5
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Step {
    Deliver,
    Duplicate,
    Gap,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Chain {
    epoch: Option<u64>,
    last: u64,
    bridge: bool,
}

impl Chain {
    pub(crate) const fn open() -> Self {
        Self {
            epoch: None,
            last: 0,
            bridge: true,
        }
    }

    pub(crate) const fn anchored(epoch: u64, seq: u64) -> Self {
        Self {
            epoch: Some(epoch),
            last: seq,
            bridge: true,
        }
    }

    pub(crate) fn step(&mut self, epoch: u64, seq: u64, prev: Option<u64>) -> Step {
        let Some(current) = self.epoch else {
            *self = Self {
                epoch: Some(epoch),
                last: seq,
                bridge: false,
            };
            return Step::Deliver;
        };
        if epoch != current {
            return Step::Gap;
        }
        if seq <= self.last {
            return Step::Duplicate;
        }
        let linked = if self.bridge {
            prev.is_none_or(|prev| prev <= self.last)
        } else {
            prev == Some(self.last)
        };
        if !linked {
            return Step::Gap;
        }
        self.last = seq;
        self.bridge = false;
        Step::Deliver
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Sequencer {
    epoch: Option<u64>,
    offset: u64,
    published: u64,
}

impl Sequencer {
    pub(crate) fn snapshot(&mut self, epoch: u64, seq: u64) -> u64 {
        if self.epoch == Some(epoch) && self.offset.saturating_add(seq) <= self.published {
            self.offset = self.published.saturating_sub(seq).saturating_add(1);
        }
        self.map(epoch, seq)
    }

    pub(crate) fn map(&mut self, epoch: u64, seq: u64) -> u64 {
        if self.epoch != Some(epoch) {
            if self.epoch.is_some() {
                self.offset = self.published;
            }
            self.epoch = Some(epoch);
        }
        let mapped = self.offset.saturating_add(seq);
        self.published = self.published.max(mapped);
        mapped
    }
}

#[derive(Debug)]
pub(crate) struct Seen {
    keys: HashSet<TradeKey>,
    order: VecDeque<TradeKey>,
    capacity: usize,
}

impl Seen {
    pub(crate) fn new(capacity: usize) -> Self {
        Self {
            keys: HashSet::new(),
            order: VecDeque::new(),
            capacity: capacity.max(1),
        }
    }

    pub(crate) fn contains(&self, key: TradeKey) -> bool {
        self.keys.contains(&key)
    }

    pub(crate) fn insert(&mut self, key: TradeKey) -> bool {
        if !self.keys.insert(key) {
            return false;
        }
        self.order.push_back(key);
        while self.order.len() > self.capacity {
            if let Some(old) = self.order.pop_front() {
                self.keys.remove(&old);
            }
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn detail_snapshots_and_deltas_do_not_reverse_the_cut() {
        let mut cut = DetailCursor::default();
        assert!(cut.accept(15, 20, true));
        assert!(!cut.accept(15, 19, true));
        assert!(!cut.accept(15, 20, false));
        assert!(cut.accept(15, 20, true));
        assert!(cut.accept(15, 21, false));
        assert!(!cut.accept(15, 20, true));
        assert!(cut.accept(16, 1, true));
    }

    #[test]
    fn only_dropped_book_branches_restart() {
        for action in 1..=5 {
            assert_eq!(restart_on_drop(true, action), action == 5);
            assert!(!restart_on_drop(false, action));
        }
    }

    #[test]
    fn sparse_chain_follows_previous_sequence() {
        let mut chain = Chain::anchored(15, 100);
        assert_eq!(
            chain.step(15, 104, Some(98)),
            Step::Deliver,
            "bridge below the anchor"
        );
        assert_eq!(
            chain.step(15, 109, Some(104)),
            Step::Deliver,
            "sparse but linked"
        );
        assert_eq!(chain.step(15, 109, Some(104)), Step::Duplicate);
        assert_eq!(chain.step(15, 107, Some(100)), Step::Duplicate);
        assert_eq!(
            chain.step(15, 120, Some(110)),
            Step::Gap,
            "skipped a publication"
        );
        assert_eq!(
            chain.step(15, 110, Some(109)),
            Step::Deliver,
            "a gap does not move the chain"
        );
    }

    #[test]
    fn bridge_must_not_start_after_the_anchor() {
        let mut chain = Chain::anchored(15, 100);
        assert_eq!(chain.step(15, 120, Some(105)), Step::Gap);
        let mut chain = Chain::anchored(15, 100);
        assert_eq!(
            chain.step(15, 101, None),
            Step::Deliver,
            "no predecessor is a valid bridge"
        );
        assert_eq!(
            chain.step(15, 102, None),
            Step::Gap,
            "only the bridge may omit it"
        );
    }

    #[test]
    fn epoch_change_is_a_gap_and_open_chains_anchor_on_first_frame() {
        let mut chain = Chain::anchored(15, 100);
        assert_eq!(chain.step(16, 101, Some(100)), Step::Gap);
        let mut open = Chain::open();
        assert_eq!(open.step(16, 5000, Some(4000)), Step::Deliver);
        assert_eq!(open.step(16, 5001, Some(4999)), Step::Gap);
        assert_eq!(open.step(16, 5002, Some(5000)), Step::Deliver);
    }

    #[test]
    fn snapshot_reseed_rebases_same_epoch_and_following_deltas() {
        let mut sequencer = Sequencer::default();
        assert_eq!(sequencer.map(15, 100), 100);
        assert_eq!(sequencer.snapshot(15, 80), 101);
        assert_eq!(sequencer.map(15, 81), 102);
        assert_eq!(sequencer.snapshot(15, 81), 103);
        assert!(sequencer.snapshot(16, 1) > 103);
    }

    #[test]
    fn published_book_sequences_never_go_backwards_across_epochs() {
        let mut sequencer = Sequencer::default();
        assert_eq!(sequencer.map(15, 2_000_000), 2_000_000);
        assert_eq!(sequencer.map(15, 2_000_007), 2_000_007);
        let after = sequencer.map(16, 3);
        assert!(after > 2_000_007);
        assert!(sequencer.map(16, 4) > after);
    }

    #[test]
    fn seen_trades_are_bounded_and_deduplicated() {
        let mut seen = Seen::new(2);
        assert!(seen.insert((1, 0)));
        assert!(!seen.insert((1, 0)));
        assert!(seen.insert((1, 1)));
        assert!(seen.insert((2, 0)));
        assert!(!seen.contains((1, 0)), "the oldest key is evicted");
        assert!(seen.contains((2, 0)));
    }
}
