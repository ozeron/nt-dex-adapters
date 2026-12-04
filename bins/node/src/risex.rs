//! `RISEx` public market data recording, catalog replay and trade reconciliation.
//!
//! `record-risex` streams full incremental books, derived quotes, trades, oracle mark and index
//! prices, expected funding, closed one-minute LAST bars, instrument status and open interest into
//! a fresh catalog, and fails unless every requested market has a recorded book.
//! `replay-risex` rebuilds every book from the catalog, counts crossed states and sequence
//! regressions, and replays all rows through a data-only backtest. The first definition of each
//! instrument seeds the engine and later definitions replay at their recorded times. Unless
//! `--offline` is given, each market is reconciled with the venue's REST history from its first
//! to its last book batch: every venue trade after the first book block and at least five seconds
//! before the last batch must be recorded, every recorded trade must exist at the venue with the
//! same price, size and side, and no trade ID may be recorded twice. Trades the client missed
//! while reconnecting are not read back, so a recording with a reconnect fails here. Every bar must equal the
//! venue's REST candle, appear once, and every candle with volume that closed after the first
//! batch and at least a minute before the last needs a bar.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use anyhow::Context;
use log::LevelFilter;
use nautilus_common::{
    actor::{DataActor, DataActorConfig, DataActorCore},
    enums::Environment,
    logging::logger::LoggerConfig,
    nautilus_actor,
};
use nautilus_core::UnixNanos;
use nautilus_live::node::LiveNode;
use nautilus_model::{
    data::{
        Bar, BarType, CustomData, Data, FundingRateUpdate, IndexPriceUpdate, InstrumentStatus,
        MarkPriceUpdate, OrderBookDelta, OrderBookDeltas, QuoteTick, TradeTick,
    },
    enums::{BookAction, BookType},
    identifiers::{ClientId, InstrumentId, TraderId},
    instruments::{Instrument, InstrumentAny},
    orderbook::OrderBook,
};
use nt_dex_risex::{
    RISEX,
    config::RisexDataClientConfig,
    factories::RisexDataClientFactory,
    http::RisexHttpClient,
    instrument_id,
    open_interest::{OPEN_INTEREST, open_interest_data_type, register_risex_custom_data},
};

const DEFAULT_MARKETS: [&str; 2] = ["BTC", "ETH"];
const MINUTE_NS: u64 = 60_000_000_000;
const MARGIN_NS: u64 = 5_000_000_000;
const FEEDS: [&str; 9] = [
    "trades",
    "quotes",
    "book batches",
    "marks",
    "index prices",
    "funding updates",
    "bars",
    "statuses",
    "open interest values",
];

#[derive(Debug, Default)]
struct Counts([AtomicU64; 9]);

impl Counts {
    fn bump(&self, feed: usize) {
        if let Some(count) = self.0.get(feed) {
            count.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn get(&self) -> [u64; 9] {
        self.0.each_ref().map(|count| count.load(Ordering::Relaxed))
    }
}

fn describe(counts: [u64; 9]) -> String {
    counts
        .iter()
        .zip(FEEDS)
        .map(|(count, feed)| format!("{count} {feed}"))
        .collect::<Vec<_>>()
        .join(", ")
}

#[derive(Debug)]
struct Feeds {
    core: DataActorCore,
    ids: Vec<InstrumentId>,
    bars: Vec<BarType>,
    client: Option<ClientId>,
    counts: Arc<Counts>,
}

nautilus_actor!(Feeds);

fn minute_bar(id: InstrumentId) -> anyhow::Result<BarType> {
    format!("{id}-1-MINUTE-LAST-EXTERNAL")
        .parse()
        .map_err(anyhow::Error::msg)
}

impl Feeds {
    fn new(ids: Vec<InstrumentId>, counts: Arc<Counts>) -> anyhow::Result<Self> {
        Ok(Self {
            core: DataActorCore::new(DataActorConfig {
                log_events: false,
                log_commands: false,
                ..Default::default()
            }),
            bars: ids
                .iter()
                .map(|id| minute_bar(*id))
                .collect::<anyhow::Result<_>>()?,
            ids,
            client: Some(ClientId::from(RISEX)),
            counts,
        })
    }
}

impl DataActor for Feeds {
    fn on_start(&mut self) -> anyhow::Result<()> {
        let (ids, client) = (self.ids.clone(), self.client);
        self.subscribe_trades(ids.clone(), client, None);
        self.subscribe_quotes(ids.clone(), client, None);
        self.subscribe_book_deltas(ids.clone(), BookType::L2_MBP, None, client, true, None);
        self.subscribe_mark_prices(ids.clone(), client, None);
        self.subscribe_index_prices(ids.clone(), client, None);
        self.subscribe_funding_rates(ids.clone(), client, None);
        self.subscribe_instrument_status(ids.clone(), client, None);
        self.subscribe_bars(self.bars.clone(), client, None);
        for id in ids {
            self.subscribe_data(open_interest_data_type(id), client, None);
        }
        Ok(())
    }

    fn on_stop(&mut self) -> anyhow::Result<()> {
        let (ids, client) = (self.ids.clone(), self.client);
        self.unsubscribe_trades(ids.clone(), client, None);
        self.unsubscribe_quotes(ids.clone(), client, None);
        self.unsubscribe_book_deltas(ids.clone(), client, None);
        self.unsubscribe_mark_prices(ids.clone(), client, None);
        self.unsubscribe_index_prices(ids.clone(), client, None);
        self.unsubscribe_funding_rates(ids.clone(), client, None);
        self.unsubscribe_instrument_status(ids.clone(), client, None);
        self.unsubscribe_bars(self.bars.clone(), client, None);
        for id in ids {
            self.unsubscribe_data(open_interest_data_type(id), client, None);
        }
        Ok(())
    }

    fn on_trade(&mut self, _: &TradeTick) -> anyhow::Result<()> {
        self.counts.bump(0);
        Ok(())
    }

    fn on_quote(&mut self, _: &QuoteTick) -> anyhow::Result<()> {
        self.counts.bump(1);
        Ok(())
    }

    fn on_book_deltas(&mut self, _: &OrderBookDeltas) -> anyhow::Result<()> {
        self.counts.bump(2);
        Ok(())
    }

    fn on_mark_price(&mut self, _: &MarkPriceUpdate) -> anyhow::Result<()> {
        self.counts.bump(3);
        Ok(())
    }

    fn on_index_price(&mut self, _: &IndexPriceUpdate) -> anyhow::Result<()> {
        self.counts.bump(4);
        Ok(())
    }

    fn on_funding_rate(&mut self, _: &FundingRateUpdate) -> anyhow::Result<()> {
        self.counts.bump(5);
        Ok(())
    }

    fn on_bar(&mut self, _: &Bar) -> anyhow::Result<()> {
        self.counts.bump(6);
        Ok(())
    }

    fn on_instrument_status(&mut self, _: &InstrumentStatus) -> anyhow::Result<()> {
        self.counts.bump(7);
        Ok(())
    }

    fn on_data(&mut self, data: &CustomData) -> anyhow::Result<()> {
        if data.data_type.type_name() == OPEN_INTEREST {
            self.counts.bump(8);
        }
        Ok(())
    }
}

fn record_args(
    args: &[&str],
) -> anyhow::Result<(
    BTreeSet<InstrumentId>,
    RisexDataClientConfig,
    Option<Duration>,
)> {
    let mut args = args.iter().copied();
    let mut ids = BTreeSet::new();
    let mut config = RisexDataClientConfig::default();
    let mut duration = None;
    while let Some(arg) = args.next() {
        match arg {
            "--seconds" => {
                let secs: u64 = args
                    .next()
                    .context("--seconds requires a duration")?
                    .parse()?;
                anyhow::ensure!(secs > 0, "duration must be positive");
                duration = Some(Duration::from_secs(secs));
            }
            "--debug-frames" => config.debug_frames = true,
            flag if flag.starts_with("--") => anyhow::bail!("unknown option {flag}"),
            base => {
                ids.insert(instrument_id(&base.to_uppercase())?);
            }
        }
    }
    if ids.is_empty() {
        for base in DEFAULT_MARKETS {
            ids.insert(instrument_id(base)?);
        }
    }
    Ok((ids, config, duration))
}

pub(crate) async fn record(dir: &str, args: &[&str]) -> anyhow::Result<()> {
    let (ids, config, duration) = record_args(args)?;
    let dir = dir.trim_end_matches('/');
    anyhow::ensure!(!dir.is_empty(), "give a dedicated RISEx catalog path");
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
    let mut node = LiveNode::builder(TraderId::from("RISEX-RECORDER-001"), Environment::Live)?
        .with_logging(logging)
        .with_delay_post_stop_secs(2)
        .with_streaming_config(streaming)
        .add_data_client(
            Some(RISEX.to_owned()),
            Box::new(RisexDataClientFactory),
            Box::new(config),
        )?
        .build()?;
    let counts = Arc::new(Counts::default());
    node.add_actor(Feeds::new(
        ids.iter().copied().collect(),
        Arc::clone(&counts),
    )?)?;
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
        "unpromoted RISEx files"
    );
    log::info!("Live actor saw {}", describe(counts.get()));
    let (books, _) = batches(crate::open_catalog(dir).order_book_deltas(None, None, None)?)?;
    windows(&books, &ids)?;
    Ok(())
}

#[derive(Debug, Default)]
struct BookStats {
    batches: usize,
    snapshots: usize,
    crossed: usize,
    regressions: usize,
}

fn batches(
    rows: Vec<OrderBookDelta>,
) -> anyhow::Result<(Vec<OrderBookDeltas>, BTreeMap<InstrumentId, BookStats>)> {
    let mut pending: HashMap<InstrumentId, Vec<OrderBookDelta>> = HashMap::new();
    let mut books: HashMap<InstrumentId, OrderBook> = HashMap::new();
    let mut last: HashMap<InstrumentId, u64> = HashMap::new();
    let mut stats: BTreeMap<InstrumentId, BookStats> = BTreeMap::new();
    let mut out = Vec::new();
    for row in rows {
        let id = row.instrument_id;
        let batch = pending.entry(id).or_default();
        batch.push(row);
        if row.flags & crate::F_LAST == 0 {
            continue;
        }
        let deltas = OrderBookDeltas::new_checked(id, std::mem::take(batch))?;
        let stat = stats.entry(id).or_default();
        let book = books
            .entry(id)
            .or_insert_with(|| OrderBook::new(id, BookType::L2_MBP));
        let snapshot = deltas
            .deltas
            .first()
            .is_some_and(|delta| delta.action == BookAction::Clear);
        anyhow::ensure!(
            snapshot || stat.batches > 0,
            "{id} book starts without a snapshot"
        );
        book.apply_deltas(&deltas)?;
        stat.batches = stat.batches.saturating_add(1);
        stat.snapshots = stat.snapshots.saturating_add(usize::from(snapshot));
        if let (Some(bid), Some(ask)) = (book.best_bid_price(), book.best_ask_price())
            && bid >= ask
        {
            stat.crossed = stat.crossed.saturating_add(1);
        }
        let previous = last.insert(id, deltas.sequence).unwrap_or_default();
        if deltas.sequence < previous {
            stat.regressions = stat.regressions.saturating_add(1);
        }
        out.push(deltas);
    }
    anyhow::ensure!(
        pending.values().all(Vec::is_empty),
        "incomplete book batch in catalog"
    );
    Ok((out, stats))
}

pub(crate) async fn replay(dir: &str, args: &[&str]) -> anyhow::Result<()> {
    let offline = match args {
        [] => false,
        ["--offline"] => true,
        _ => anyhow::bail!("usage: replay-risex <catalog-dir> [--offline]"),
    };
    register_risex_custom_data();
    let mut catalog = crate::open_catalog(dir);
    let trades = catalog.trade_ticks(None, None, None)?;
    let quotes = catalog.quote_ticks(None, None, None)?;
    let (books, stats) = batches(catalog.order_book_deltas(None, None, None)?)?;
    let windows = windows(&books, &BTreeSet::new())?;
    let marks = catalog.query::<MarkPriceUpdate>(None, None, None, None, None, true)?;
    let indexes = catalog.query::<IndexPriceUpdate>(None, None, None, None, None, true)?;
    let funding = catalog.funding_rates(None, None, None)?;
    let bars = catalog.bars(None, None, None)?;
    let statuses = catalog.query::<InstrumentStatus>(None, None, None, None, None, true)?;
    let interest =
        catalog.query_custom_data_dynamic(OPEN_INTEREST, None, None, None, None, None, true)?;
    let ids: BTreeSet<InstrumentId> = trades
        .iter()
        .map(|t| t.instrument_id)
        .chain(quotes.iter().map(|q| q.instrument_id))
        .chain(marks.iter().map(|m| m.instrument_id))
        .chain(windows.keys().copied())
        .collect();
    anyhow::ensure!(
        !ids.is_empty() && ids.iter().all(|id| id.venue.as_str() == RISEX),
        "catalog has no RISEx data or mixes venues"
    );
    let (instruments, revisions) = definitions(catalog.query_instruments(None)?, &ids)?;
    println!(
        "{} later instrument definitions replay at their recorded times",
        revisions.len()
    );
    for (id, stat) in &stats {
        println!(
            "{id}: {} book batches, {} snapshots, {} crossed states, {} sequence regressions",
            stat.batches, stat.snapshots, stat.crossed, stat.regressions
        );
    }
    let wanted = [
        trades.len(),
        quotes.len(),
        books.len(),
        marks.len(),
        indexes.len(),
        funding.len(),
        bars.len(),
        statuses.len(),
        interest.len(),
    ]
    .map(|n| u64::try_from(n).unwrap_or(u64::MAX));
    let data: Vec<Data> = trades
        .iter()
        .copied()
        .map(Data::Trade)
        .chain(quotes.into_iter().map(Data::Quote))
        .chain(books.into_iter().map(|b| Data::BookDeltas(Box::new(b))))
        .chain(marks.into_iter().map(Data::MarkPrice))
        .chain(indexes.into_iter().map(Data::IndexPrice))
        .chain(funding.into_iter().map(Data::FundingRate))
        .chain(bars.iter().copied().map(Data::Bar))
        .chain(statuses.into_iter().map(Data::InstrumentStatus))
        .chain(interest)
        .chain(revisions)
        .collect();
    let mut engine = crate::ondo::replay_engine(RISEX, true, &instruments, data)?;
    let counts = Arc::new(Counts::default());
    engine.add_actor(Feeds::new(
        ids.iter().copied().collect(),
        Arc::clone(&counts),
    )?)?;
    engine.run(None, None, None, false)?;
    let delivered = counts.get();
    println!("replayed {} of {}", describe(delivered), describe(wanted));
    anyhow::ensure!(
        delivered == wanted,
        "RISEx replay delivered a different count"
    );
    if !offline {
        reconcile(&trades, &bars, &windows).await?;
    }
    let crossed: usize = stats.values().map(|s| s.crossed).sum();
    let regressions: usize = stats.values().map(|s| s.regressions).sum();
    anyhow::ensure!(
        crossed == 0 && regressions == 0,
        "RISEx books had {crossed} crossed states and {regressions} sequence regressions"
    );
    Ok(())
}

#[derive(Debug)]
struct Window {
    first_block: u64,
    start: u64,
    end: u64,
}

fn windows(
    books: &[OrderBookDeltas],
    required: &BTreeSet<InstrumentId>,
) -> anyhow::Result<BTreeMap<InstrumentId, Window>> {
    let mut windows: BTreeMap<InstrumentId, Window> = BTreeMap::new();
    for book in books {
        let block = book.sequence >> 20;
        let time = book.ts_event.as_u64();
        let window = windows.entry(book.instrument_id).or_insert(Window {
            first_block: block,
            start: time,
            end: time,
        });
        window.first_block = window.first_block.min(block);
        window.start = window.start.min(time);
        window.end = window.end.max(time);
    }
    let missing: Vec<_> = required
        .iter()
        .filter(|id| !windows.contains_key(id))
        .map(ToString::to_string)
        .collect();
    anyhow::ensure!(
        missing.is_empty(),
        "requested RISEx markets without a recorded book: {}",
        missing.join(", ")
    );
    Ok(windows)
}

fn definitions(
    rows: Vec<InstrumentAny>,
    ids: &BTreeSet<InstrumentId>,
) -> anyhow::Result<(Vec<InstrumentAny>, Vec<Data>)> {
    let mut by_id: BTreeMap<InstrumentId, Vec<InstrumentAny>> = BTreeMap::new();
    for row in rows.into_iter().filter(|row| ids.contains(&row.id())) {
        by_id.entry(row.id()).or_default().push(row);
    }
    let missing: Vec<_> = ids
        .iter()
        .filter(|id| !by_id.contains_key(id))
        .map(ToString::to_string)
        .collect();
    anyhow::ensure!(
        missing.is_empty(),
        "missing RISEx instrument definitions: {}",
        missing.join(", ")
    );
    let mut seeds = Vec::new();
    let mut updates = Vec::new();
    for (_, mut versions) in by_id {
        versions.sort_by_key(Instrument::ts_init);
        let mut versions = versions.into_iter();
        let Some(mut last) = versions.next() else {
            continue;
        };
        seeds.push(last.clone());
        for version in versions {
            if definition(&version) != definition(&last) {
                updates.push(Data::Instrument(Box::new(version.clone())));
                last = version;
            }
        }
    }
    Ok((seeds, updates))
}

fn definition(instrument: &InstrumentAny) -> String {
    format!(
        "{} {} {} {} {:?} {:?} {} {:?}",
        instrument.price_increment(),
        instrument.price_precision(),
        instrument.size_increment(),
        instrument.size_precision(),
        instrument.min_quantity(),
        instrument.max_quantity(),
        instrument.multiplier(),
        instrument.lot_size(),
    )
}

async fn reconcile(
    trades: &[TradeTick],
    bars: &[Bar],
    windows: &BTreeMap<InstrumentId, Window>,
) -> anyhow::Result<()> {
    let config = RisexDataClientConfig::default();
    let http = RisexHttpClient::new(&config.url_http, config.io_timeout_secs)?;
    let specs: HashMap<_, _> = http
        .markets()
        .await?
        .into_iter()
        .map(|listing| (listing.spec.id, listing.spec))
        .collect();
    let mut mismatched = 0_usize;
    for (id, window) in windows {
        let spec = *specs
            .get(id)
            .with_context(|| format!("{id} is no longer listed"))?;
        let mine: Vec<_> = trades.iter().filter(|t| t.instrument_id == *id).collect();
        let bars: Vec<_> = bars
            .iter()
            .filter(|b| b.bar_type.instrument_id() == *id)
            .collect();
        let start = window.start.saturating_sub(MARGIN_NS);
        let end = window.end.saturating_add(MARGIN_NS);
        let venue = http
            .trades(spec, UnixNanos::from(start), UnixNanos::from(end))
            .await?;
        let candles: BTreeMap<u64, Bar> = http
            .bars(
                spec,
                minute_bar(*id)?,
                Some(UnixNanos::from(start)),
                Some(UnixNanos::from(end.saturating_add(MINUTE_NS))),
                None,
            )
            .await?
            .into_iter()
            .map(|bar| (bar.ts_event.as_u64(), bar))
            .collect();
        mismatched = mismatched
            .saturating_add(reconcile_trades(*id, &mine, &venue, window)?)
            .saturating_add(reconcile_bars(*id, &bars, &candles, window));
    }
    anyhow::ensure!(
        mismatched == 0,
        "{mismatched} RISEx trades or bars did not reconcile"
    );
    Ok(())
}

fn block_of(trade: &TradeTick) -> anyhow::Result<u64> {
    trade
        .trade_id
        .as_str()
        .split('-')
        .next()
        .and_then(|block| block.parse().ok())
        .context("malformed RISEx trade ID")
}

fn reconcile_trades(
    id: InstrumentId,
    mine: &[&TradeTick],
    venue: &[TradeTick],
    window: &Window,
) -> anyhow::Result<usize> {
    let last_time = window.end.saturating_sub(MARGIN_NS);
    let mut expected = BTreeSet::new();
    for trade in venue {
        if block_of(trade)? > window.first_block && trade.ts_event.as_u64() <= last_time {
            expected.insert(trade.trade_id);
        }
    }
    let at_venue: BTreeMap<_, _> = venue.iter().map(|t| (t.trade_id, t)).collect();
    let recorded: BTreeMap<_, _> = mine.iter().map(|t| (t.trade_id, *t)).collect();
    let repeated = mine.len().saturating_sub(recorded.len());
    let missing = expected
        .iter()
        .filter(|trade_id| !recorded.contains_key(trade_id))
        .count();
    let differing = recorded
        .iter()
        .filter(|(trade_id, trade)| {
            !at_venue.get(trade_id).is_some_and(|v| {
                v.price == trade.price
                    && v.size == trade.size
                    && v.aggressor_side == trade.aggressor_side
            })
        })
        .count();
    println!(
        "{id}: after block {} until {last_time}: recorded {}, venue {}, repeated IDs {repeated}, missing from recording {missing}, absent or different at venue {differing}",
        window.first_block,
        mine.len(),
        expected.len(),
    );
    Ok(missing.saturating_add(differing).saturating_add(repeated))
}

fn reconcile_bars(
    id: InstrumentId,
    bars: &[&Bar],
    candles: &BTreeMap<u64, Bar>,
    window: &Window,
) -> usize {
    let closes: BTreeSet<u64> = bars.iter().map(|b| b.ts_event.as_u64()).collect();
    let repeated = bars.len().saturating_sub(closes.len());
    let differing = bars
        .iter()
        .filter(|bar| {
            !candles.get(&bar.ts_event.as_u64()).is_some_and(|c| {
                c.open == bar.open
                    && c.high == bar.high
                    && c.low == bar.low
                    && c.close == bar.close
                    && c.volume == bar.volume
            })
        })
        .count();
    let span = window.start.saturating_add(1)..=window.end.saturating_sub(MINUTE_NS);
    let unbarred = candles
        .iter()
        .filter(|(close, candle)| {
            span.contains(*close) && candle.volume.is_positive() && !closes.contains(*close)
        })
        .count();
    println!(
        "{id}: {} one-minute bars, {repeated} repeated, {differing} different from the REST candle, {unbarred} traded minutes without a bar",
        bars.len()
    );
    differing.saturating_add(unbarred).saturating_add(repeated)
}

#[cfg(test)]
mod tests {
    use super::*;
    use nautilus_model::{
        data::BookOrder,
        enums::OrderSide,
        identifiers::Symbol,
        instruments::CryptoPerpetual,
        types::{Currency, Price, Quantity},
    };

    fn perp(tick: &str, ts: u64) -> anyhow::Result<InstrumentAny> {
        let usdc = Currency::USDC();
        let tick = Price::from(tick);
        let lot = Quantity::from("0.001");
        Ok(InstrumentAny::CryptoPerpetual(
            CryptoPerpetual::builder()
                .instrument_id(InstrumentId::from("BTC-PERP.RISEX"))
                .raw_symbol(Symbol::from("BTC/USDC"))
                .base_currency(Currency::BTC())
                .quote_currency(usdc)
                .settlement_currency(usdc)
                .is_inverse(false)
                .price_precision(tick.precision)
                .size_precision(lot.precision)
                .price_increment(tick)
                .size_increment(lot)
                .ts_event(ts.into())
                .ts_init(ts.into())
                .build()?,
        ))
    }

    #[test]
    fn a_definition_change_seeds_the_first_and_replays_the_rest() -> anyhow::Result<()> {
        let id = InstrumentId::from("BTC-PERP.RISEX");
        let ids = BTreeSet::from([id]);
        let rows = vec![perp("0.01", 5)?, perp("0.1", 1)?, perp("0.1", 1)?];
        let (seeds, mut data) = definitions(rows, &ids)?;
        assert_eq!(seeds.len(), 1);
        assert_eq!(seeds[0].price_increment(), Price::from("0.1"));
        assert_eq!(data.len(), 1);
        let snapshot = 32_u8;
        let mut clear = OrderBookDelta::clear(id, 6, 6.into(), 6.into());
        clear.flags = snapshot;
        let level = BookOrder::new(
            OrderSide::Buy,
            Price::from("100.01"),
            Quantity::from("1.000"),
            0,
        );
        let add = OrderBookDelta::new(
            id,
            BookAction::Add,
            level,
            snapshot | crate::F_LAST,
            6,
            6.into(),
            6.into(),
        );
        data.push(Data::BookDeltas(Box::new(OrderBookDeltas::new(
            id,
            vec![clear, add],
        ))));
        let mut engine = crate::ondo::replay_engine(RISEX, true, &seeds, data)?;
        engine.run(None, None, None, false)?;
        assert!(definitions(Vec::new(), &ids).is_err());
        Ok(())
    }

    #[test]
    fn a_requested_market_without_a_book_fails() {
        let required = BTreeSet::from([InstrumentId::from("BTC-PERP.RISEX")]);
        assert!(windows(&[], &required).is_err());
    }

    fn bar(open: &str, close: u64) -> anyhow::Result<Bar> {
        Ok(Bar::new(
            minute_bar(InstrumentId::from("BTC-PERP.RISEX"))?,
            Price::from(open),
            Price::from("102.0"),
            Price::from("99.0"),
            Price::from("101.0"),
            Quantity::from("2.000"),
            close.into(),
            close.into(),
        ))
    }

    #[test]
    fn repeated_differing_and_missing_bars_fail() -> anyhow::Result<()> {
        let id = InstrumentId::from("BTC-PERP.RISEX");
        let close = 2 * MINUTE_NS;
        let candles = BTreeMap::from([(close, bar("100.0", close)?)]);
        let window = Window {
            first_block: 0,
            start: 0,
            end: 4 * MINUTE_NS,
        };
        let good = bar("100.0", close)?;
        assert_eq!(reconcile_bars(id, &[&good], &candles, &window), 0);
        assert_eq!(reconcile_bars(id, &[&good, &good], &candles, &window), 1);
        let different = bar("100.5", close)?;
        assert_eq!(reconcile_bars(id, &[&different], &candles, &window), 1);
        assert_eq!(reconcile_bars(id, &[], &candles, &window), 1);
        Ok(())
    }
}
