//! `TxFlow` public market data: live recording into a streaming catalog, deterministic replay,
//! and trade reconciliation against the venue's one-minute `candleSnapshot` statistics.
//!
//! - `record-txflow` subscribes trades, quotes, L2 deltas, mark, index and funding per market.
//! - `replay-txflow` rebuilds each book from the catalog, counts crossed states and sequence gaps
//!   (a delta batch whose sequence is not the previous plus one; snapshots restart the count),
//!   then replays every row through a data-only backtest and checks each delivery against it.
//! - `reconcile-txflow` compares recorded trades per complete minute with the venue's trade count
//!   `n` and base volume `v` for the same minutes.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap, VecDeque},
    mem::Discriminant,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};

use anyhow::Context;
use log::LevelFilter;
use nautilus_backtest::{
    config::{BacktestEngineConfig, SimulatedVenueConfig},
    engine::BacktestEngine,
};
use nautilus_common::{
    actor::{DataActor, DataActorConfig, DataActorCore},
    enums::Environment,
    logging::logger::LoggerConfig,
    nautilus_actor,
};
use nautilus_execution::models::fee::{FeeModelAny, MakerTakerFeeModel};
use nautilus_live::node::LiveNode;
use nautilus_model::data::NautilusDataType;
use nautilus_model::{
    data::{
        Data, FundingRateUpdate, HasTsInit, IndexPriceUpdate, MarkPriceUpdate, OrderBookDelta,
        OrderBookDeltas, QuoteTick, TradeTick,
    },
    enums::{AccountType, BookAction, BookType, OmsType},
    identifiers::{ActorId, ClientId, InstrumentId, TraderId, Venue},
    instruments::Instrument,
    orderbook::OrderBook,
    types::{Currency, Money},
};
use nautilus_persistence::backend::parquet::catalog::ParquetDataCatalog;
use nt_dex_txflow::{
    TXFLOW, config::TxflowDataClientConfig, factories::TxflowDataClientFactory,
    http::TxflowHttpClient, instrument_id,
};
use rust_decimal::Decimal;
use std::ops::Range;

const DEFAULT_MARKETS: [&str; 2] = ["BTC-USDC", "ETH-USDC"];
const MINUTE_NS: u64 = 60_000_000_000;

type Expected = HashMap<(InstrumentId, Discriminant<Data>), VecDeque<Data>>;

#[derive(Debug)]
struct Feeds {
    core: DataActorCore,
    ids: Vec<InstrumentId>,
    expected: Option<Expected>,
    delivered: Arc<AtomicU64>,
    mismatch: Arc<AtomicBool>,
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
            delivered: Arc::default(),
            mismatch: Arc::default(),
        }
    }

    fn check(&mut self, actual: &Data) -> anyhow::Result<()> {
        if let Err(error) = self.compare(actual) {
            self.mismatch.store(true, Ordering::Relaxed);
            return Err(error);
        }
        self.delivered.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    fn compare(&mut self, actual: &Data) -> anyhow::Result<()> {
        let Some(expected) = &mut self.expected else {
            return Ok(());
        };
        let row = expected
            .get_mut(&(actual.instrument_id(), std::mem::discriminant(actual)))
            .and_then(VecDeque::pop_front)
            .context("unexpected TxFlow event during replay")?;
        anyhow::ensure!(
            row == *actual && row.ts_init() == actual.ts_init() && same_detail(&row, actual),
            "TxFlow replay differs: expected {row:?}, got {actual:?}"
        );
        Ok(())
    }
}

fn same_detail(left: &Data, right: &Data) -> bool {
    match (left, right) {
        (Data::Trade(a), Data::Trade(b)) => {
            a.ts_event == b.ts_event
                && a.size == b.size
                && a.price.precision == b.price.precision
                && a.size.precision == b.size.precision
                && a.aggressor_side == b.aggressor_side
        }
        (Data::Quote(a), Data::Quote(b)) => {
            a.ts_event == b.ts_event
                && a.bid_price.precision == b.bid_price.precision
                && a.ask_price.precision == b.ask_price.precision
                && a.bid_size.precision == b.bid_size.precision
                && a.ask_size.precision == b.ask_size.precision
        }
        (Data::BookDeltas(a), Data::BookDeltas(b)) => {
            a.ts_event == b.ts_event
                && a.flags == b.flags
                && a.deltas.len() == b.deltas.len()
                && a.deltas.iter().zip(&b.deltas).all(|(x, y)| {
                    x == y
                        && x.order.side == y.order.side
                        && x.order.price.precision == y.order.price.precision
                        && x.order.price == y.order.price
                        && x.order.size == y.order.size
                        && x.order.size.precision == y.order.size.precision
                })
        }
        (Data::MarkPrice(a), Data::MarkPrice(b)) => a.value.precision == b.value.precision,
        (Data::IndexPrice(a), Data::IndexPrice(b)) => a.value.precision == b.value.precision,
        (Data::FundingRate(a), Data::FundingRate(b)) => {
            a.ts_event == b.ts_event && a.next_funding_ns == b.next_funding_ns
        }
        _ => false,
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
        self.check(&Data::Trade(*value))
    }
    fn on_quote(&mut self, value: &QuoteTick) -> anyhow::Result<()> {
        self.check(&Data::Quote(*value))
    }
    fn on_book_deltas(&mut self, value: &OrderBookDeltas) -> anyhow::Result<()> {
        self.check(&Data::BookDeltas(Box::new(value.clone())))
    }
    fn on_mark_price(&mut self, value: &MarkPriceUpdate) -> anyhow::Result<()> {
        self.check(&Data::MarkPrice(*value))
    }
    fn on_index_price(&mut self, value: &IndexPriceUpdate) -> anyhow::Result<()> {
        self.check(&Data::IndexPrice(*value))
    }
    fn on_funding_rate(&mut self, value: &FundingRateUpdate) -> anyhow::Result<()> {
        self.check(&Data::FundingRate(*value))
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
    let staging = format!("{dir}.staging");
    anyhow::ensure!(
        !Path::new(&staging).exists(),
        "staging directory already exists"
    );
    crate::ondo::fresh_directory(dir)?;
    crate::ondo::fresh_directory(&staging)?;
    let streaming = crate::record::streaming_config(dir, Duration::from_mins(15), &staging)?;
    let logging = LoggerConfig {
        stdout_level: if config.debug_frames {
            LevelFilter::Debug
        } else {
            LevelFilter::Info
        },
        ..Default::default()
    };
    let mut node = LiveNode::builder(TraderId::from("TXFLOW-RECORDER-001"), Environment::Live)?
        .with_logging(logging)
        .with_delay_post_stop_secs(2)
        .with_streaming_config(streaming)
        .add_data_client(
            Some(TXFLOW.to_owned()),
            Box::new(TxflowDataClientFactory),
            Box::new(config),
        )?
        .build()?;
    let feeds = Feeds::new(ids.iter().copied().collect(), None);
    let delivered = Arc::clone(&feeds.delivered);
    node.add_actor(feeds)?;
    let handle = node.handle();
    let stop = duration.map(|d| {
        tokio::spawn(async move {
            tokio::time::sleep(d).await;
            handle.stop();
        })
    });
    let result = node.run().await;
    if let Some(stop) = stop {
        stop.abort();
    }
    node.dispose();
    result?;
    anyhow::ensure!(
        crate::record::staged_files(Path::new(&staging))?.is_empty(),
        "unpromoted TxFlow files"
    );
    verify_recorded_markets(dir, &ids)?;
    log::info!(
        "TxFlow recorder delivered {} events",
        delivered.load(Ordering::Relaxed)
    );
    Ok(())
}

fn verify_recorded_markets(dir: &str, wanted: &BTreeSet<InstrumentId>) -> anyhow::Result<()> {
    let recorded = recording_minutes(&crate::open_catalog(dir))?;
    for id in wanted {
        anyhow::ensure!(
            recorded.contains_key(id),
            "no recorded TxFlow market data for requested {id}"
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

fn check_books(
    rows: Vec<OrderBookDelta>,
) -> anyhow::Result<(Vec<OrderBookDeltas>, BTreeMap<InstrumentId, BookCheck>)> {
    let mut pending = HashMap::<InstrumentId, Vec<OrderBookDelta>>::new();
    let mut books = HashMap::new();
    let mut last_seq = HashMap::<InstrumentId, u64>::new();
    let mut report = BTreeMap::<InstrumentId, BookCheck>::new();
    let mut batches = Vec::new();
    for row in rows {
        let id = row.instrument_id;
        let batch = pending.entry(id).or_default();
        if let Some(first) = batch.first() {
            anyhow::ensure!(
                row.sequence == first.sequence
                    && row.ts_event == first.ts_event
                    && row.ts_init == first.ts_init
                    && row.action != BookAction::Clear,
                "incomplete book batch for {id} before sequence {}",
                row.sequence
            );
        }
        batch.push(row);
        if row.flags & crate::F_LAST == 0 {
            continue;
        }
        let deltas = OrderBookDeltas::new_checked(id, std::mem::take(batch))?;
        let check = report.entry(id).or_default();
        check.batches = check.batches.saturating_add(1);
        let snapshot = deltas
            .deltas
            .first()
            .is_some_and(|delta| delta.action == BookAction::Clear);
        if snapshot {
            check.snapshots = check.snapshots.saturating_add(1);
            books
                .entry(id)
                .or_insert_with(|| OrderBook::new(id, BookType::L2_MBP));
        } else if last_seq.get(&id).and_then(|seq| seq.checked_add(1)) != Some(deltas.sequence) {
            check.gaps = check.gaps.saturating_add(1);
            books.remove(&id);
        }
        last_seq.insert(id, deltas.sequence);
        let Some(book) = books.get_mut(&id) else {
            check.unchecked = check.unchecked.saturating_add(1);
            batches.push(deltas);
            continue;
        };
        book.apply_deltas(&deltas)?;
        if let (Some(bid), Some(ask)) = (book.best_bid_price(), book.best_ask_price())
            && bid >= ask
        {
            check.crossed = check.crossed.saturating_add(1);
        }
        batches.push(deltas);
    }
    anyhow::ensure!(
        pending.values().all(Vec::is_empty),
        "incomplete book batch in catalog"
    );
    Ok((batches, report))
}

fn replay_engine(
    instruments: &[nautilus_model::instruments::InstrumentAny],
    data: Vec<Data>,
) -> anyhow::Result<BacktestEngine> {
    let mut engine = BacktestEngine::new(BacktestEngineConfig::builder().build())?;
    engine.add_venue(
        SimulatedVenueConfig::builder()
            .venue(Venue::new(TXFLOW))
            .oms_type(OmsType::Netting)
            .account_type(AccountType::Margin)
            .book_type(BookType::L2_MBP)
            .starting_balances(vec![Money::new(1_000_000.0, Currency::USD())])
            .fee_model(FeeModelAny::MakerTaker(MakerTakerFeeModel::zero()).into())
            .trade_execution(false)
            .build()?,
    )?;
    for instrument in instruments {
        engine.add_instrument(instrument)?;
    }
    engine.add_data(data, None, true, true)?;
    Ok(engine)
}

#[expect(clippy::print_stdout, reason = "command-line report")]
pub(crate) fn replay(dir: &str) -> anyhow::Result<()> {
    let mut catalog = crate::open_catalog(dir);
    let trades = catalog.trade_ticks(None, None, None)?;
    let quotes = catalog.quote_ticks(None, None, None)?;
    let (books, report) = check_books(catalog.order_book_deltas(None, None, None)?)?;
    let marks = catalog.query::<MarkPriceUpdate>(None, None, None, None, None, true)?;
    let indexes = catalog.query::<IndexPriceUpdate>(None, None, None, None, None, true)?;
    let funding = catalog.funding_rates(None, None, None)?;
    let data: Vec<Data> = trades
        .iter()
        .copied()
        .map(Data::Trade)
        .chain(quotes.iter().copied().map(Data::Quote))
        .chain(
            books
                .into_iter()
                .map(|book| Data::BookDeltas(Box::new(book))),
        )
        .chain(marks.into_iter().map(Data::MarkPrice))
        .chain(indexes.into_iter().map(Data::IndexPrice))
        .chain(funding.into_iter().map(Data::FundingRate))
        .collect();
    let ids: BTreeSet<InstrumentId> = data.iter().map(Data::instrument_id).collect();
    anyhow::ensure!(
        !ids.is_empty() && ids.iter().all(|id| id.venue.as_str() == TXFLOW),
        "catalog has no TxFlow data or mixes venues"
    );
    let instruments: Vec<_> = catalog
        .query_instruments(None)?
        .into_iter()
        .filter(|item| ids.contains(&item.id()))
        .collect();
    anyhow::ensure!(
        instruments.len() == ids.len(),
        "missing TxFlow instrument definitions"
    );
    let mut counts = BTreeMap::<(InstrumentId, &'static str), usize>::new();
    let mut expected = Expected::new();
    for row in &data {
        let kind = match row {
            Data::Trade(_) => "trades",
            Data::Quote(_) => "quotes",
            Data::BookDeltas(_) => "book batches",
            Data::MarkPrice(_) => "marks",
            Data::IndexPrice(_) => "index prices",
            Data::FundingRate(_) => "funding",
            _ => "other",
        };
        let count = counts.entry((row.instrument_id(), kind)).or_default();
        *count = count.saturating_add(1);
        expected
            .entry((row.instrument_id(), std::mem::discriminant(row)))
            .or_default()
            .push_back(row.clone());
    }
    let total = u64::try_from(data.len())?;
    let mut engine = replay_engine(&instruments, data)?;
    let feeds = Feeds::new(ids.iter().copied().collect(), Some(expected));
    let delivered = Arc::clone(&feeds.delivered);
    let mismatch = Arc::clone(&feeds.mismatch);
    engine.add_actor(feeds)?;
    engine.run(None, None, None, false)?;
    let delivered = delivered.load(Ordering::Relaxed);
    anyhow::ensure!(
        !mismatch.load(Ordering::Relaxed) && delivered == total,
        "TxFlow replay delivered {delivered} of {total} catalog rows"
    );
    for ((id, kind), count) in &counts {
        println!("  {id}: {count} {kind}");
    }
    for (id, check) in &report {
        println!(
            "  {id}: {} book batches ({} snapshots), {} crossed states, {} catalog sequence discontinuities, {} batches without a verified book",
            check.batches, check.snapshots, check.crossed, check.gaps, check.unchecked
        );
    }
    println!("replayed and matched {delivered} TxFlow events");
    Ok(())
}

fn recording_minutes(
    catalog: &ParquetDataCatalog,
) -> anyhow::Result<BTreeMap<InstrumentId, Range<u64>>> {
    let mut bounds = BTreeMap::<InstrumentId, (u64, u64)>::new();
    for kind in [
        NautilusDataType::OrderBookDelta,
        NautilusDataType::QuoteTick,
        NautilusDataType::TradeTick,
        NautilusDataType::MarkPriceUpdate,
        NautilusDataType::IndexPriceUpdate,
        NautilusDataType::FundingRateUpdate,
    ] {
        let kind = kind.into();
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
        data::BookOrder,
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
        let path = temp.path().to_str().context("catalog path")?;
        verify_recorded_markets(path, &BTreeSet::from([id]))?;
        assert!(
            verify_recorded_markets(path, &BTreeSet::from([id, instrument_id("BTC-USDC")?]))
                .is_err()
        );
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
        let mut feeds = Feeds::new(vec![id], Some(Expected::new()));
        let unexpected = Data::MarkPrice(MarkPriceUpdate::new(
            id,
            Price::from("1"),
            1.into(),
            2.into(),
        ));
        assert!(feeds.check(&unexpected).is_err());
        assert_eq!(feeds.delivered.load(Ordering::Relaxed), 0);
        assert!(feeds.mismatch.load(Ordering::Relaxed));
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
        let (_, checks) = check_books(vec![clear, ask, bid])?;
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
        assert!(check_books(vec![partial, second]).is_err());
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
