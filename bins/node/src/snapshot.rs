//! Subscription actor and validation for L2 books published as full snapshots.
//! Live receipt histograms are opt-in. Backtest callbacks compare borrowed rows with the catalog.
//! `Snapshots::new` requires every batch to replace the book. `Snapshots::changes` accepts
//! changed-level batches (Add, Update, Delete) after a market's first snapshot, as
//! `nt_dex_support::levels::ChangedLevels` publishes them, and checks the rebuilt book instead:
//! a Clear only at the start of a batch, only Adds after a Clear, no `F_SNAPSHOT` on changed
//! levels, no more levels per side than the recorded depth, and never crossed. Snapshot Adds
//! are not required to carry `F_SNAPSHOT`, so catalogs written before changed levels replay.

use crate::replay::{Expected, Replay};
use anyhow::Context;
use nautilus_common::{
    actor::{DataActor, DataActorConfig, DataActorCore},
    nautilus_actor,
};
use nautilus_core::{UnixNanos, time::get_atomic_clock_realtime};
use nautilus_model::{
    data::{DataRef, OrderBookDeltas, QuoteTick, TradeTick},
    enums::{BookAction, BookType, RecordFlag},
    identifiers::{ClientId, InstrumentId},
    orderbook::OrderBook,
};
use std::{
    collections::{BTreeMap, HashMap},
    num::NonZeroUsize,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

#[derive(Debug)]
pub(crate) struct Histogram {
    bins: [AtomicU64; 65],
}

impl Default for Histogram {
    fn default() -> Self {
        Self {
            bins: [const { AtomicU64::new(0) }; 65],
        }
    }
}

impl Histogram {
    fn record(&self, received: UnixNanos) {
        let age = get_atomic_clock_realtime()
            .get_time_ns()
            .as_u64()
            .saturating_sub(received.as_u64());
        let micros = age.div_ceil(1_000);
        let index = 64_u32.saturating_sub(micros.saturating_sub(1).leading_zeros());
        if let Some(bin) = self.bins.get(usize::try_from(index).unwrap_or_default()) {
            bin.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub(crate) fn count(&self) -> u64 {
        self.bins
            .iter()
            .map(|bin| bin.load(Ordering::Relaxed))
            .sum()
    }

    fn percentile(&self, fraction: u64) -> u64 {
        let rank = self.count().saturating_mul(fraction).div_ceil(100);
        let mut cumulative = 0_u64;
        for (i, bin) in self.bins.iter().enumerate() {
            cumulative = cumulative.saturating_add(bin.load(Ordering::Relaxed));
            if cumulative >= rank {
                return 1_u64
                    .checked_shl(u32::try_from(i).unwrap_or(u32::MAX))
                    .unwrap_or(u64::MAX);
            }
        }
        0
    }

    pub(crate) fn report(&self, venue: &str, stream: &str) {
        log::info!(
            "{venue} {stream}: {} events, receipt-to-actor us bucket upper bounds p50={} p95={} p99={}",
            self.count(),
            self.percentile(50),
            self.percentile(95),
            self.percentile(99)
        );
    }
}

#[derive(Debug, Default)]
pub(crate) struct Observations {
    pub(crate) trades: Histogram,
    pub(crate) quotes: Histogram,
    pub(crate) books: Histogram,
    pub(crate) book_rows: AtomicU64,
}

#[derive(Debug)]
pub(crate) enum Mode {
    Subscribe,
    Measure(Arc<Observations>),
    Verify(Expected),
}

#[derive(Debug)]
pub(crate) struct Observer {
    core: DataActorCore,
    ids: Vec<InstrumentId>,
    depth: BTreeMap<InstrumentId, u16>,
    mode: Mode,
}

nautilus_actor!(Observer);

impl Observer {
    pub(crate) fn new(
        ids: Vec<InstrumentId>,
        depth: BTreeMap<InstrumentId, u16>,
        mode: Mode,
    ) -> Self {
        Self {
            core: DataActorCore::new(DataActorConfig {
                log_events: false,
                log_commands: false,
                ..Default::default()
            }),
            ids,
            depth,
            mode,
        }
    }
}

pub(crate) fn replay(mut replay: Replay, mut snapshots: Snapshots) -> anyhow::Result<usize> {
    replay.engine.add_actor(Observer::new(
        replay.ids.clone(),
        snapshots.limits.clone(),
        Mode::Verify(replay.expected.clone()),
    ))?;
    let total = replay.run(|book| snapshots.check(book))?;
    snapshots.finish()?;
    Ok(total)
}

impl DataActor for Observer {
    fn on_start(&mut self) -> anyhow::Result<()> {
        let client = self.ids.first().map(|id| ClientId::new(id.venue.as_str()));
        self.subscribe_trades(self.ids.clone(), client, None);
        self.subscribe_quotes(self.ids.clone(), client, None);
        let mut by_limit = BTreeMap::<_, Vec<_>>::new();
        for (&id, &limit) in &self.depth {
            by_limit.entry(limit).or_default().push(id);
        }
        for (limit, ids) in by_limit {
            self.subscribe_book_deltas(
                ids,
                BookType::L2_MBP,
                NonZeroUsize::new(usize::from(limit)),
                client,
                true,
                None,
            );
        }
        Ok(())
    }

    fn on_stop(&mut self) -> anyhow::Result<()> {
        let client = self.ids.first().map(|id| ClientId::new(id.venue.as_str()));
        self.unsubscribe_trades(self.ids.clone(), client, None);
        self.unsubscribe_quotes(self.ids.clone(), client, None);
        if !self.depth.is_empty() {
            self.unsubscribe_book_deltas(
                self.depth.keys().copied().collect::<Vec<_>>(),
                client,
                None,
            );
        }
        Ok(())
    }

    fn on_trade(&mut self, trade: &TradeTick) -> anyhow::Result<()> {
        match &self.mode {
            Mode::Subscribe => {}
            Mode::Measure(counts) => counts.trades.record(trade.ts_init),
            Mode::Verify(expected) => expected.check(DataRef::Trade(trade))?,
        }
        Ok(())
    }

    fn on_quote(&mut self, quote: &QuoteTick) -> anyhow::Result<()> {
        match &self.mode {
            Mode::Subscribe => {}
            Mode::Measure(counts) => counts.quotes.record(quote.ts_init),
            Mode::Verify(expected) => expected.check(DataRef::Quote(quote))?,
        }
        Ok(())
    }

    fn on_book_deltas(&mut self, book: &OrderBookDeltas) -> anyhow::Result<()> {
        match &self.mode {
            Mode::Subscribe => {}
            Mode::Measure(counts) => {
                counts
                    .book_rows
                    .fetch_add(u64::try_from(book.deltas.len())?, Ordering::Relaxed);
                counts.books.record(book.ts_init);
            }
            Mode::Verify(expected) => expected.check(DataRef::BookDeltas(book))?,
        }
        Ok(())
    }
}

#[derive(Debug)]
pub(crate) struct Snapshots {
    limits: BTreeMap<InstrumentId, u16>,
    books: HashMap<InstrumentId, OrderBook>,
    changes: bool,
}

impl Snapshots {
    pub(crate) fn new(limits: BTreeMap<InstrumentId, u16>) -> Self {
        Self {
            limits,
            books: HashMap::new(),
            changes: false,
        }
    }

    pub(crate) fn changes(limits: BTreeMap<InstrumentId, u16>) -> Self {
        Self {
            changes: true,
            ..Self::new(limits)
        }
    }

    pub(crate) fn check(&mut self, batch: &OrderBookDeltas) -> anyhow::Result<()> {
        let id = batch.instrument_id;
        let &limit = self
            .limits
            .get(&id)
            .with_context(|| format!("unrequested depth for {id}"))?;
        let replaces = batch
            .deltas
            .first()
            .is_some_and(|row| row.action == BookAction::Clear);
        anyhow::ensure!(
            replaces || (self.changes && self.books.contains_key(&id)),
            "invalid snapshot boundary for {id}"
        );
        anyhow::ensure!(
            batch
                .deltas
                .iter()
                .skip(1)
                .all(|row| row.action != BookAction::Clear),
            "Clear inside a book batch for {id}"
        );
        if self.changes {
            anyhow::ensure!(
                if replaces {
                    batch
                        .deltas
                        .iter()
                        .skip(1)
                        .all(|row| row.action == BookAction::Add)
                } else {
                    batch
                        .deltas
                        .iter()
                        .all(|row| !RecordFlag::F_SNAPSHOT.matches(row.flags))
                },
                "mixed snapshot and changed levels for {id}"
            );
        }
        let book = self
            .books
            .entry(id)
            .or_insert_with(|| OrderBook::new(id, BookType::L2_MBP));
        book.apply_deltas(batch)?;
        if limit != 0 {
            anyhow::ensure!(
                book.bids(None).count() <= usize::from(limit)
                    && book.asks(None).count() <= usize::from(limit),
                "book exceeds recorded depth {limit} for {id}"
            );
        }
        anyhow::ensure!(
            !matches!((book.best_bid_price(), book.best_ask_price()), (Some(bid), Some(ask)) if bid >= ask),
            "crossed snapshot for {id}"
        );
        Ok(())
    }

    pub(crate) fn finish(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.books.len() == self.limits.len(),
            "catalog is missing requested depth"
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nautilus_model::{
        data::{BookOrder, OrderBookDelta},
        enums::OrderSide,
        types::{Price, Quantity},
    };

    fn batch(
        rows: &[(BookAction, OrderSide, &str)],
        snapshot: bool,
    ) -> anyhow::Result<OrderBookDeltas> {
        let id: InstrumentId = "AAPL-USD.QFEX".parse()?;
        let flag = if snapshot {
            nt_dex_aster::common::F_SNAPSHOT
        } else {
            0
        };
        let mut deltas = Vec::new();
        for (index, &(action, side, px)) in rows.iter().enumerate() {
            let last = if index.saturating_add(1) == rows.len() {
                crate::F_LAST
            } else {
                0
            };
            let mut row = if action == BookAction::Clear {
                OrderBookDelta::clear(id, 1, 1.into(), 1.into())
            } else {
                let size = if action == BookAction::Delete {
                    "0"
                } else {
                    "1"
                };
                OrderBookDelta::new_checked(
                    id,
                    action,
                    BookOrder::new(side, Price::from(px), Quantity::from(size), 0),
                    0,
                    1,
                    1.into(),
                    1.into(),
                )?
            };
            row.flags = flag | last;
            deltas.push(row);
        }
        OrderBookDeltas::new_checked(id, deltas)
    }

    #[test]
    fn changed_levels_are_checked_against_the_rebuilt_book() -> anyhow::Result<()> {
        use BookAction::{Add, Clear, Delete, Update};
        use OrderSide::{Buy, Sell};
        let id: InstrumentId = "AAPL-USD.QFEX".parse()?;
        let full = batch(
            &[(Clear, Buy, "0"), (Add, Buy, "10"), (Add, Sell, "11")],
            true,
        )?;
        let diff = batch(&[(Delete, Buy, "10"), (Add, Buy, "9")], false)?;
        let mut strict = Snapshots::new(BTreeMap::from([(id, 1)]));
        strict.check(&full)?;
        assert!(strict.check(&diff).is_err());

        let mut changes = Snapshots::changes(BTreeMap::from([(id, 1)]));
        assert!(changes.check(&diff).is_err(), "changes before a snapshot");
        changes.check(&full)?;
        changes.check(&diff)?;
        changes.check(&batch(&[(Update, Buy, "9")], false)?)?;
        assert!(
            changes.check(&batch(&[(Add, Buy, "8")], false)?).is_err(),
            "deeper than recorded"
        );
        let mut changes = Snapshots::changes(BTreeMap::from([(id, 2)]));
        changes.check(&full)?;
        assert!(
            changes.check(&batch(&[(Add, Sell, "9")], false)?).is_err(),
            "crossed"
        );
        assert!(
            changes.check(&batch(&[(Add, Buy, "9")], true)?).is_err(),
            "snapshot flag without Clear"
        );
        assert!(
            changes
                .check(&batch(&[(Update, Buy, "10"), (Clear, Buy, "0")], false)?)
                .is_err()
        );
        let update_in_snapshot = batch(&[(Clear, Buy, "0"), (Update, Buy, "10")], true)?;
        assert!(changes.check(&update_in_snapshot).is_err());
        let mut unflagged = batch(
            &[(Clear, Buy, "0"), (Add, Buy, "10"), (Add, Sell, "12")],
            true,
        )?;
        for row in unflagged.deltas.iter_mut().skip(1) {
            row.flags &= !nt_dex_aster::common::F_SNAPSHOT;
        }
        changes.check(&unflagged)?;
        changes.finish()
    }
}
