//! Subscription actor and validation for full L2 snapshots.
//! Live receipt histograms are opt-in. Backtest callbacks compare borrowed rows with the catalog.

use crate::replay::{Expected, Replay};
use anyhow::Context;
use nautilus_common::{
    actor::{DataActor, DataActorConfig, DataActorCore},
    nautilus_actor,
};
use nautilus_core::{UnixNanos, time::get_atomic_clock_realtime};
use nautilus_model::{
    data::{DataRef, OrderBookDeltas, QuoteTick, TradeTick},
    enums::{BookAction, BookType, OrderSide},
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

pub(crate) fn replay(
    mut replay: Replay,
    depth: BTreeMap<InstrumentId, u16>,
) -> anyhow::Result<usize> {
    replay.engine.add_actor(Observer::new(
        replay.ids.clone(),
        depth.clone(),
        Mode::Verify(replay.expected.clone()),
    ))?;
    let mut snapshots = Snapshots::new(depth);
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
}

impl Snapshots {
    pub(crate) fn new(limits: BTreeMap<InstrumentId, u16>) -> Self {
        Self {
            limits,
            books: HashMap::new(),
        }
    }

    pub(crate) fn check(&mut self, batch: &OrderBookDeltas) -> anyhow::Result<()> {
        let id = batch.instrument_id;
        let &limit = self
            .limits
            .get(&id)
            .with_context(|| format!("unrequested depth for {id}"))?;
        anyhow::ensure!(
            batch
                .deltas
                .first()
                .is_some_and(|row| row.action == BookAction::Clear),
            "invalid snapshot boundary for {id}"
        );
        if limit != 0 {
            let (mut bids, mut asks) = (0_usize, 0_usize);
            for row in &batch.deltas {
                match row.order.side {
                    Some(OrderSide::Buy) => bids = bids.saturating_add(1),
                    Some(OrderSide::Sell) => asks = asks.saturating_add(1),
                    None => {}
                }
            }
            anyhow::ensure!(
                bids <= usize::from(limit) && asks <= usize::from(limit),
                "book exceeds recorded depth {limit} for {id}"
            );
        }
        let book = self
            .books
            .entry(id)
            .or_insert_with(|| OrderBook::new(id, BookType::L2_MBP));
        book.apply_deltas(batch)?;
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
