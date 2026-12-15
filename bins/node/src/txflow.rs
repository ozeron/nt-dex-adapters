//! `TxFlow` public market data: live recording into a streaming catalog, deterministic replay,
//! and trade reconciliation against the venue's one-minute `candleSnapshot` statistics.
//!
//! - `record-txflow` subscribes trades, quotes, L2 deltas, mark, index and funding per market.
//! - `record-txflow` then requires a book snapshot for every requested market and, for every
//!   market and feed the actor received, at least as many rows in the catalog as it received.
//!   It fails if the client quarantined any venue message, since that row is missing.
//! - `replay-txflow` rebuilds each book from the catalog and fails on any crossed state it can
//!   verify. Sequence discontinuities (a delta batch whose sequence is not the previous plus one;
//!   snapshots restart the count) are reported apart, because an empty wire delta leaves no row.
//!   The recorder stamps every item with a distinct `ts_init` in publication order, so replay
//!   requires distinct stamps and checks every delivery against the next catalog row in that
//!   merged order, not per market and type.
//! - `reconcile-txflow` compares recorded trades per complete minute with the venue's trade count
//!   `n` and base volume `v` for the same minutes.

use std::{
    cell::RefCell,
    collections::{BTreeMap, BTreeSet, HashMap},
    rc::Rc,
    time::Duration,
};

use crate::replay::{Expected, Order, Replay};
use anyhow::Context;
use nautilus_common::{
    actor::{DataActor, DataActorConfig, DataActorCore},
    nautilus_actor,
};
use nautilus_model::data::NautilusDataType;
use nautilus_model::{
    data::{
        DataRef, FundingRateUpdate, IndexPriceUpdate, MarkPriceUpdate, OrderBookDeltas, QuoteTick,
        TradeTick,
    },
    enums::{BookAction, BookType},
    identifiers::{ActorId, ClientId, InstrumentId},
    orderbook::OrderBook,
};
use nautilus_persistence::backend::parquet::catalog::ParquetDataCatalog;
use nt_dex_txflow::{
    TXFLOW, config::TxflowDataClientConfig, factories::TxflowDataClientFactory,
    http::TxflowHttpClient, instrument_id,
};
use rust_decimal::Decimal;
use std::ops::Range;

const STREAMS: &[NautilusDataType] = &[
    NautilusDataType::TradeTick,
    NautilusDataType::QuoteTick,
    NautilusDataType::OrderBookDelta,
    NautilusDataType::MarkPriceUpdate,
    NautilusDataType::IndexPriceUpdate,
    NautilusDataType::FundingRateUpdate,
];

const DEFAULT_MARKETS: [&str; 2] = ["BTC-USDC", "ETH-USDC"];
const MINUTE_NS: u64 = 60_000_000_000;

type FeedCounts = BTreeMap<(InstrumentId, &'static str), u64>;

#[derive(Debug)]
struct Feeds {
    core: DataActorCore,
    ids: Vec<InstrumentId>,
    expected: Option<Expected>,
    per_feed: Rc<RefCell<FeedCounts>>,
}

fn kind(data: DataRef<'_>) -> &'static str {
    match data {
        DataRef::Trade(_) => "trades",
        DataRef::Quote(_) => "quotes",
        DataRef::BookDeltas(_) => "book batches",
        DataRef::MarkPrice(_) => "marks",
        DataRef::IndexPrice(_) => "index prices",
        DataRef::FundingRate(_) => "funding",
        _ => "other",
    }
}

nautilus_actor!(Feeds);

impl Feeds {
    fn new(ids: Vec<InstrumentId>, expected: Option<Expected>) -> Self {
        Self {
            core: DataActorCore::new(DataActorConfig {
                actor_id: Some(ActorId::from("TXFLOW-FEEDS")),
                log_events: false,
                log_commands: false,
            }),
            ids,
            expected,
            per_feed: Rc::default(),
        }
    }

    fn check(&mut self, actual: DataRef<'_>) -> anyhow::Result<()> {
        if let Some(expected) = &self.expected {
            expected.check(actual)?;
        }
        let mut per_feed = self.per_feed.borrow_mut();
        let count = per_feed
            .entry((actual.instrument_id(), kind(actual)))
            .or_default();
        *count = count.saturating_add(1);
        Ok(())
    }
}

impl DataActor for Feeds {
    fn on_start(&mut self) -> anyhow::Result<()> {
        let client = Some(ClientId::from(TXFLOW));
        let ids = self.ids.clone();
        self.subscribe_trades(ids.clone(), client, None);
        self.subscribe_quotes(ids.clone(), client, None);
        self.subscribe_book_deltas(ids.clone(), BookType::L2_MBP, None, client, true, None);
        self.subscribe_mark_prices(ids.clone(), client, None);
        self.subscribe_index_prices(ids.clone(), client, None);
        self.subscribe_funding_rates(ids, client, None);
        Ok(())
    }

    fn on_stop(&mut self) -> anyhow::Result<()> {
        let client = Some(ClientId::from(TXFLOW));
        let ids = self.ids.clone();
        self.unsubscribe_trades(ids.clone(), client, None);
        self.unsubscribe_quotes(ids.clone(), client, None);
        self.unsubscribe_book_deltas(ids.clone(), client, None);
        self.unsubscribe_mark_prices(ids.clone(), client, None);
        self.unsubscribe_index_prices(ids.clone(), client, None);
        self.unsubscribe_funding_rates(ids, client, None);
        Ok(())
    }

    fn on_trade(&mut self, value: &TradeTick) -> anyhow::Result<()> {
        self.check(DataRef::Trade(value))
    }
    fn on_quote(&mut self, value: &QuoteTick) -> anyhow::Result<()> {
        self.check(DataRef::Quote(value))
    }
    fn on_book_deltas(&mut self, value: &OrderBookDeltas) -> anyhow::Result<()> {
        self.check(DataRef::BookDeltas(value))
    }
    fn on_mark_price(&mut self, value: &MarkPriceUpdate) -> anyhow::Result<()> {
        self.check(DataRef::MarkPrice(value))
    }
    fn on_index_price(&mut self, value: &IndexPriceUpdate) -> anyhow::Result<()> {
        self.check(DataRef::IndexPrice(value))
    }
    fn on_funding_rate(&mut self, value: &FundingRateUpdate) -> anyhow::Result<()> {
        self.check(DataRef::FundingRate(value))
    }
}

pub(crate) async fn record(dir: &str, args: &[&str]) -> anyhow::Result<()> {
    let mut args = args.iter().copied();
    let mut ids = BTreeSet::new();
    let mut config = TxflowDataClientConfig::default();
    let mut duration = None;
    while let Some(arg) = args.next() {
        match arg {
            "--seconds" => {
                let secs = args
                    .next()
                    .context("--seconds requires a duration")?
                    .parse()?;
                anyhow::ensure!(secs > 0, "duration must be positive");
                duration = Some(Duration::from_secs(secs));
            }
            "--debug-frames" => config.debug_frames = true,
            flag if flag.starts_with("--") => anyhow::bail!("unknown option {flag}"),
            name => {
                ids.insert(instrument_id(&name.to_uppercase())?);
            }
        }
    }
    if ids.is_empty() {
        for name in DEFAULT_MARKETS {
            ids.insert(instrument_id(name)?);
        }
    }
    let dir = dir.trim_end_matches('/');
    let streaming = crate::record::fresh_streaming(dir)?;
    let quarantined = config.quarantined.clone();
    let mut node = crate::record::node(
        "TXFLOW-RECORDER-001",
        streaming,
        config.debug_frames,
        Box::new(TxflowDataClientFactory),
        Box::new(config),
    )?;
    let feeds = Feeds::new(ids.iter().copied().collect(), None);
    let per_feed = Rc::clone(&feeds.per_feed);
    node.add_actor(feeds)?;
    crate::record::run(&mut node, dir, duration, &quarantined).await?;
    let per_feed = per_feed.borrow();
    verify_recorded_markets(dir, &ids, &per_feed)?;
    log::info!(
        "TxFlow recorder delivered {} events",
        per_feed.values().copied().fold(0_u64, u64::saturating_add)
    );
    Ok(())
}

fn persisted_counts(dir: &str) -> anyhow::Result<(FeedCounts, BTreeMap<InstrumentId, BookCheck>)> {
    let mut catalog = crate::open_catalog(dir);
    let mut counts = FeedCounts::new();
    let mut books = Books::default();
    crate::replay::scan_catalog(&mut catalog, STREAMS, |row| {
        if let DataRef::BookDeltas(book) = row {
            books.check(book)?;
        }
        let count = counts.entry((row.instrument_id(), kind(row))).or_default();
        *count = count.saturating_add(1);
        Ok(())
    })?;
    Ok((counts, books.report))
}

fn verify_recorded_markets(
    dir: &str,
    wanted: &BTreeSet<InstrumentId>,
    delivered: &FeedCounts,
) -> anyhow::Result<()> {
    let (persisted, books) = persisted_counts(dir)?;
    for id in wanted {
        anyhow::ensure!(
            books.get(id).is_some_and(|check| check.snapshots > 0),
            "no TxFlow book snapshot recorded for requested {id}"
        );
    }
    for (&(id, kind), &received) in delivered {
        let stored = persisted.get(&(id, kind)).copied().unwrap_or(0);
        anyhow::ensure!(
            stored >= received,
            "TxFlow {id} {kind}: the actor received {received} but the catalog holds {stored}"
        );
    }
    Ok(())
}

#[derive(Debug, Default)]
struct BookCheck {
    batches: usize,
    snapshots: usize,
    crossed: usize,
    gaps: usize,
    unchecked: usize,
}

#[derive(Debug, Default)]
struct Books {
    live: HashMap<InstrumentId, OrderBook>,
    last_seq: HashMap<InstrumentId, u64>,
    report: BTreeMap<InstrumentId, BookCheck>,
}

impl Books {
    fn check(&mut self, deltas: &OrderBookDeltas) -> anyhow::Result<()> {
        let id = deltas.instrument_id;
        let check = self.report.entry(id).or_default();
        check.batches = check.batches.saturating_add(1);
        let snapshot = deltas
            .deltas
            .first()
            .is_some_and(|delta| delta.action == BookAction::Clear);
        if snapshot {
            check.snapshots = check.snapshots.saturating_add(1);
            self.live
                .entry(id)
                .or_insert_with(|| OrderBook::new(id, BookType::L2_MBP));
        } else if self.last_seq.get(&id).and_then(|seq| seq.checked_add(1)) != Some(deltas.sequence)
        {
            check.gaps = check.gaps.saturating_add(1);
            self.live.remove(&id);
        }
        self.last_seq.insert(id, deltas.sequence);
        let Some(book) = self.live.get_mut(&id) else {
            check.unchecked = check.unchecked.saturating_add(1);
            return Ok(());
        };
        book.apply_deltas(deltas)?;
        if let (Some(bid), Some(ask)) = (book.best_bid_price(), book.best_ask_price())
            && bid >= ask
        {
            check.crossed = check.crossed.saturating_add(1);
        }
        Ok(())
    }
}

#[cfg(test)]
fn check_books(
    rows: &[nautilus_model::data::OrderBookDelta],
) -> anyhow::Result<BTreeMap<InstrumentId, BookCheck>> {
    let mut books = Books::default();
    for book in crate::replay::batches(rows)? {
        books.check(&book)?;
    }
    Ok(books.report)
}

fn uncrossed(report: &BTreeMap<InstrumentId, BookCheck>) -> anyhow::Result<()> {
    let crossed: Vec<_> = report
        .iter()
        .filter(|(_, check)| check.crossed > 0)
        .map(|(id, check)| format!("{id} ({})", check.crossed))
        .collect();
    anyhow::ensure!(
        crossed.is_empty(),
        "TxFlow replay found verified crossed books: {}",
        crossed.join(", ")
    );
    Ok(())
}

#[expect(clippy::print_stdout, reason = "command-line report")]
pub(crate) fn replay(dir: &str) -> anyhow::Result<()> {
    let mut replay = Replay::open(dir, TXFLOW, STREAMS, Order::Publication)?;
    anyhow::ensure!(
        replay.book_ids.len() == replay.ids.len(),
        "missing TxFlow book for a recorded market"
    );
    let feeds = Feeds::new(replay.ids.clone(), Some(replay.expected.clone()));
    let per_feed = Rc::clone(&feeds.per_feed);
    replay.engine.add_actor(feeds)?;
    let mut books = Books::default();
    let delivered = replay.run(|book| books.check(book))?;
    let report = books.report;
    let counts = per_feed.borrow();
    for ((id, kind), count) in counts.iter() {
        println!("  {id}: {count} {kind}");
    }
    for (id, check) in &report {
        println!(
            "  {id}: {} book batches ({} snapshots), {} crossed states, {} catalog sequence discontinuities, {} batches without a verified book",
            check.batches, check.snapshots, check.crossed, check.gaps, check.unchecked
        );
    }
    uncrossed(&report)?;
    println!("replayed and matched {delivered} TxFlow events in publication order");
    Ok(())
}

fn recording_minutes(
    catalog: &ParquetDataCatalog,
) -> anyhow::Result<BTreeMap<InstrumentId, Range<u64>>> {
    let mut bounds = BTreeMap::<InstrumentId, (u64, u64)>::new();
    for kind in STREAMS {
        let kind = kind.clone().into();
        for name in catalog.list_instruments(&kind)? {
            let id: InstrumentId = name.parse()?;
            anyhow::ensure!(id.venue.as_str() == TXFLOW, "unexpected venue for {id}");
            for (start, end) in catalog.get_intervals(&kind, Some(&name))? {
                let span = bounds.entry(id).or_insert((start, end));
                span.0 = span.0.min(start);
                span.1 = span.1.max(end);
            }
        }
    }
    Ok(bounds
        .into_iter()
        .map(|(id, (start, end))| (id, start.div_ceil(MINUTE_NS)..end / MINUTE_NS))
        .collect())
}

#[expect(clippy::print_stdout, reason = "command-line report")]
pub(crate) async fn reconcile(dir: &str) -> anyhow::Result<()> {
    let mut catalog = crate::open_catalog(dir);
    let trades = catalog.trade_ticks(None, None, None)?;
    let mut by_minute = BTreeMap::<InstrumentId, BTreeMap<u64, (u64, Decimal)>>::new();
    for trade in &trades {
        let minute = trade.ts_event.as_u64() / MINUTE_NS;
        let slot = by_minute
            .entry(trade.instrument_id)
            .or_default()
            .entry(minute)
            .or_default();
        slot.0 = slot.0.saturating_add(1);
        slot.1 = slot
            .1
            .checked_add(trade.size.as_decimal())
            .context("volume overflow")?;
    }
    let coverage = recording_minutes(&catalog)?;
    anyhow::ensure!(
        !coverage.is_empty(),
        "no complete TxFlow market-minutes to compare"
    );
    let config = TxflowDataClientConfig::default();
    let http = TxflowHttpClient::new(&config.url_http, config.io_timeout_secs)?;
    let (_, specs) = http.instruments().await?;
    let mut all_match = true;
    for (id, full) in coverage {
        let minutes = by_minute.entry(id).or_default();
        let spec = specs
            .iter()
            .find(|spec| spec.id == id)
            .with_context(|| format!("{id} is no longer listed"))?;
        if full.is_empty() {
            println!("  {id}: no complete minute to reconcile");
            all_match = false;
            continue;
        }
        let stats = http
            .minute_stats(
                *spec,
                full.start.saturating_mul(60_000),
                full.end.saturating_mul(60_000),
            )
            .await?;
        let venue: BTreeMap<u64, (u64, Decimal)> = stats
            .into_iter()
            .map(|bar| (bar.open_ms / 60_000, (bar.trades, bar.volume)))
            .collect();
        let (mut ours_n, mut venue_n, mut ours_v, mut venue_v, mut differing) =
            (0_u64, 0_u64, Decimal::ZERO, Decimal::ZERO, Vec::new());
        for minute in full.clone() {
            let mine = minutes.get(&minute).copied().unwrap_or_default();
            let theirs = *venue
                .get(&minute)
                .with_context(|| format!("missing venue candle for {id} at minute {minute}"))?;
            ours_n = ours_n.saturating_add(mine.0);
            venue_n = venue_n.saturating_add(theirs.0);
            ours_v = ours_v.checked_add(mine.1).context("volume overflow")?;
            venue_v = venue_v.checked_add(theirs.1).context("volume overflow")?;
            if mine.0 != theirs.0 || mine.1 != theirs.1 {
                differing.push((minute, mine, theirs));
            }
        }
        all_match &= differing.is_empty();
        println!(
            "  {id}: {} complete minutes, recorded {ours_n} trades / {ours_v} base, venue {venue_n} trades / {venue_v} base, {} minutes differ",
            full.end.saturating_sub(full.start),
            differing.len()
        );
        for (minute, mine, theirs) in differing.iter().take(10) {
            println!(
                "    minute {}: recorded {} / {}, venue {} / {}",
                nautilus_core::UnixNanos::from(minute.saturating_mul(MINUTE_NS)).to_rfc3339(),
                mine.0,
                mine.1,
                theirs.0,
                theirs.1
            );
        }
    }
    anyhow::ensure!(
        all_match,
        "TxFlow trade reconciliation failed or had insufficient coverage"
    );
    println!("trade counts and volumes match the venue candles");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use nautilus_model::{
        data::{BookOrder, Data, DataBatch, OrderBookDelta},
        enums::OrderSide,
        types::{Price, Quantity},
    };

    #[test]
    fn mark_only_market_uses_full_receipt_minutes() -> anyhow::Result<()> {
        let temp = tempfile::tempdir()?;
        let catalog = crate::open_catalog(temp.path().to_str().context("catalog path")?);
        let id = instrument_id("ETH-USDC")?;
        let marks = [MINUTE_NS, 190_000_000_000].map(|ts| {
            Data::MarkPrice(MarkPriceUpdate::new(
                id,
                Price::from("10"),
                ts.into(),
                ts.into(),
            ))
        });
        catalog.write_data_enum(&marks, None, None, None)?;
        assert_eq!(recording_minutes(&catalog)?.get(&id), Some(&(1..3)));
        Ok(())
    }

    #[test]
    fn a_recording_without_a_snapshot_or_with_a_lost_feed_fails() -> anyhow::Result<()> {
        let temp = tempfile::tempdir()?;
        let path = temp.path().to_str().context("catalog path")?;
        let catalog = crate::open_catalog(path);
        let id = instrument_id("ETH-USDC")?;
        let mark = Data::MarkPrice(MarkPriceUpdate::new(
            id,
            Price::from("10"),
            MINUTE_NS.into(),
            MINUTE_NS.into(),
        ));
        catalog.write_data_enum(&[mark], None, None, None)?;
        let wanted = BTreeSet::from([id]);
        let marks_only = FeedCounts::from([((id, "marks"), 1)]);
        let error = verify_recorded_markets(path, &wanted, &marks_only)
            .err()
            .context("a recording without a book snapshot passed")?;
        assert!(error.to_string().contains("snapshot"));
        let mut clear = OrderBookDelta::clear(id, 1, 2.into(), 2.into());
        clear.flags &= !crate::F_LAST;
        let add = OrderBookDelta::new_checked(
            id,
            BookAction::Add,
            BookOrder::new(OrderSide::Buy, Price::from("9"), Quantity::from("1"), 0),
            crate::F_LAST,
            1,
            2.into(),
            2.into(),
        )?;
        catalog.write_data_enum(
            &[Data::BookDelta(clear), Data::BookDelta(add)],
            None,
            None,
            None,
        )?;
        let delivered = FeedCounts::from([((id, "marks"), 1), ((id, "book batches"), 1)]);
        verify_recorded_markets(path, &wanted, &delivered)?;
        let mut lost = delivered;
        lost.insert((id, "trades"), 3);
        let error = verify_recorded_markets(path, &wanted, &lost)
            .err()
            .context("a lost trade feed passed")?;
        assert!(error.to_string().contains("trades"));
        Ok(())
    }

    #[test]
    fn replay_requires_the_merged_publication_order() -> anyhow::Result<()> {
        let id = instrument_id("BTC-USDC")?;
        let mark = MarkPriceUpdate::new(id, Price::from("1"), 1.into(), 1.into());
        let index = IndexPriceUpdate::new(id, Price::from("1"), 1.into(), 2.into());
        let expected = Expected::new(Order::Publication);
        expected.add(DataBatch::IndexPrice(vec![index].into()));
        expected.add(DataBatch::MarkPrice(vec![mark].into()));
        assert!(expected.check(DataRef::IndexPrice(&index)).is_err());
        let tied = IndexPriceUpdate::new(id, Price::from("1"), 1.into(), 1.into());
        let expected = Expected::new(Order::Publication);
        expected.add(DataBatch::MarkPrice(vec![mark].into()));
        expected.add(DataBatch::IndexPrice(vec![tied].into()));
        expected.check(DataRef::MarkPrice(&mark))?;
        assert!(expected.check(DataRef::IndexPrice(&tied)).is_err());
        Ok(())
    }

    #[test]
    fn a_verified_crossed_book_fails_replay() -> anyhow::Result<()> {
        let id = instrument_id("BTC-USDC")?;
        let mut clear = OrderBookDelta::clear(id, 1, 1.into(), 1.into());
        clear.flags &= !crate::F_LAST;
        let level = |seq: u64, side, px: &str| {
            OrderBookDelta::new_checked(
                id,
                BookAction::Update,
                BookOrder::new(side, Price::from(px), Quantity::from("1"), 0),
                crate::F_LAST,
                seq,
                seq.into(),
                seq.into(),
            )
        };
        let ask = level(1, OrderSide::Sell, "100")?;
        let bid = level(2, OrderSide::Buy, "101")?;
        let checks = check_books(&[clear, ask, bid])?;
        assert_eq!(checks.get(&id).map(|check| check.crossed), Some(1));
        assert!(uncrossed(&checks).is_err());
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn empty_recording_cannot_match_the_venue() -> anyhow::Result<()> {
        let temp = tempfile::tempdir()?;
        let error = reconcile(temp.path().to_str().context("catalog path")?)
            .await
            .err()
            .context("empty recording passed")?;
        assert!(error.to_string().contains("no complete"));
        Ok(())
    }

    #[test]
    fn unexpected_callback_cannot_satisfy_replay_total() -> anyhow::Result<()> {
        let id = instrument_id("BTC-USDC")?;
        let expected = Expected::new(Order::Publication);
        let mut feeds = Feeds::new(vec![id], Some(expected.clone()));
        let unexpected = Data::MarkPrice(MarkPriceUpdate::new(
            id,
            Price::from("1"),
            1.into(),
            2.into(),
        ));
        assert!(feeds.check(DataRef::from(&unexpected)).is_err());
        assert!(feeds.per_feed.borrow().is_empty());
        assert!(expected.finish_window().is_err());
        Ok(())
    }

    #[test]
    fn skipped_sequence_cannot_prove_a_crossed_book() -> anyhow::Result<()> {
        let id = instrument_id("BTC-USDC")?;
        let mut clear = OrderBookDelta::clear(id, 1, 1.into(), 1.into());
        clear.flags &= !crate::F_LAST;
        let level = |seq: u64, side, px: &str| {
            OrderBookDelta::new_checked(
                id,
                BookAction::Update,
                BookOrder::new(side, Price::from(px), Quantity::from("1"), 0),
                crate::F_LAST,
                seq,
                seq.into(),
                seq.into(),
            )
        };
        let ask = level(1, OrderSide::Sell, "100")?;
        let bid = level(3, OrderSide::Buy, "101")?;
        let checks = check_books(&[clear, ask, bid])?;
        let check = checks.get(&id).context("missing book check")?;
        assert_eq!((check.gaps, check.crossed, check.unchecked), (1, 0, 1));
        Ok(())
    }

    #[test]
    fn missing_last_flag_cannot_join_two_book_events() -> anyhow::Result<()> {
        let id = instrument_id("BTC-USDC")?;
        let first = OrderBookDelta::clear(id, 10, 100.into(), 101.into());
        let mut second = OrderBookDelta::clear(id, 11, 102.into(), 103.into());
        second.flags |= crate::F_LAST;
        let mut partial = first;
        partial.flags &= !crate::F_LAST;
        assert!(check_books(&[partial, second]).is_err());
        Ok(())
    }

    #[test]
    fn replay_rejects_changed_book_side_and_precision() -> anyhow::Result<()> {
        let id = instrument_id("BTC-USDC")?;
        let delta = OrderBookDelta::new_checked(
            id,
            BookAction::Update,
            BookOrder::new(
                OrderSide::Buy,
                Price::from("1.0"),
                Quantity::from("1.00"),
                0,
            ),
            crate::F_LAST,
            10,
            100.into(),
            101.into(),
        )?;
        let batch = |row| -> anyhow::Result<_> {
            Ok(Data::BookDeltas(Box::new(OrderBookDeltas::new_checked(
                id,
                vec![row],
            )?)))
        };
        let same_detail = |a: &Data, b: &Data| crate::replay::same_detail(a.into(), b.into());
        let original = batch(delta)?;
        let mut changed = delta;
        changed.order.side = Some(OrderSide::Sell);
        assert!(!same_detail(&original, &batch(changed)?));
        changed = delta;
        changed.order.price = Price::from("1.00");
        assert!(!same_detail(&original, &batch(changed)?));
        let Data::BookDeltas(mut changed) = batch(delta)? else {
            anyhow::bail!("expected book batch")
        };
        changed.flags ^= crate::F_LAST;
        assert!(!same_detail(&original, &Data::BookDeltas(changed)));
        Ok(())
    }
}
