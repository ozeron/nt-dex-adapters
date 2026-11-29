//! Opt-in Ondo market-data recording and deterministic catalog replay.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque},
    fs::File,
    io::{BufRead, BufReader},
    num::NonZeroUsize,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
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
use nautilus_core::{
    DurationNanos, UnixNanos, datetime::iso8601_to_unix_nanos, time::get_atomic_clock_realtime,
};
use nautilus_execution::models::fee::{FeeModelAny, MakerTakerFeeModel};
use nautilus_live::node::LiveNode;
use nautilus_model::{
    data::{Data, OrderBookDelta, OrderBookDeltas, QuoteTick, TradeTick},
    enums::{AccountType, BookAction, BookType, OmsType, OrderSide},
    identifiers::{ClientId, InstrumentId, TraderId, Venue},
    instruments::{Instrument, InstrumentAny},
    orderbook::OrderBook,
    types::{Currency, Money},
};
use nt_dex_ondo_perps::{
    ONDO_PERPS,
    config::{MAX_BOOK_DEPTH, OndoDataClientConfig},
    factories::OndoDataClientFactory,
    instrument_id,
    parse::{self, TickSpec},
};
use serde::{Deserialize, Serialize};
use url::Url;

const DEFAULT_MARKET: &str = "US500-USD.P";
const DAY_NS: u64 = 86_400_000_000_000;
const DEPTH_MANIFEST: &str = "ondo-depth.json";

#[derive(Deserialize, Serialize)]
struct RecordingDepth {
    version: u8,
    depth_by_instrument: BTreeMap<InstrumentId, Option<u16>>,
}

impl RecordingDepth {
    fn write(&self, catalog: &str) -> anyhow::Result<()> {
        let file = File::options()
            .write(true)
            .create_new(true)
            .open(Path::new(catalog).join(DEPTH_MANIFEST))?;
        Ok(serde_json::to_writer_pretty(file, self)?)
    }

    fn read(catalog: &str) -> anyhow::Result<Option<Self>> {
        let path = Path::new(catalog).join(DEPTH_MANIFEST);
        match File::open(&path) {
            Ok(file) => serde_json::from_reader(BufReader::new(file))
                .map(Some)
                .with_context(|| format!("read Ondo depth manifest {}", path.display())),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error).context("open Ondo depth manifest"),
        }
    }

    fn subscriptions(&self) -> BTreeMap<InstrumentId, u16> {
        self.depth_by_instrument
            .iter()
            .filter_map(|(&id, &depth)| depth.map(|limit| (id, limit)))
            .collect()
    }

    fn check(&self, books: &[OrderBookDeltas]) -> anyhow::Result<()> {
        anyhow::ensure!(self.version == 1, "unsupported Ondo depth manifest version");
        let limits = self.subscriptions();
        let mut seen = HashSet::new();
        for book in books {
            let id = book.instrument_id;
            let &limit = limits
                .get(&id)
                .with_context(|| format!("unrecorded Ondo depth for {id}"))?;
            anyhow::ensure!(
                limit <= MAX_BOOK_DEPTH,
                "invalid recorded Ondo depth for {id}"
            );
            if limit != 0 {
                let (mut bids, mut asks) = (0_usize, 0_usize);
                for row in &book.deltas {
                    match row.order.side {
                        Some(OrderSide::Buy) => bids = bids.saturating_add(1),
                        Some(OrderSide::Sell) => asks = asks.saturating_add(1),
                        None => {}
                    }
                }
                anyhow::ensure!(
                    bids <= usize::from(limit) && asks <= usize::from(limit),
                    "Ondo book exceeds recorded depth {limit} for {id}"
                );
            }
            seen.insert(id);
        }
        anyhow::ensure!(
            seen.len() == limits.len(),
            "Ondo catalog is missing requested depth"
        );
        Ok(())
    }
}

#[derive(Debug)]
struct Histogram {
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

    fn count(&self) -> u64 {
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

    fn report(&self, stream: &str) {
        log::info!(
            "Ondo {stream}: {} events, receipt-to-actor us bucket upper bounds p50={} p95={} p99={}",
            self.count(),
            self.percentile(50),
            self.percentile(95),
            self.percentile(99)
        );
    }
}

#[derive(Debug, Default)]
struct Observations {
    trades: Histogram,
    quotes: Histogram,
    books: Histogram,
    book_rows: AtomicU64,
}

#[derive(Debug)]
struct ReplayRows {
    trades: VecDeque<TradeTick>,
    quotes: VecDeque<QuoteTick>,
    books: VecDeque<OrderBookDeltas>,
}

#[derive(Debug)]
pub(crate) struct Observer {
    core: DataActorCore,
    ids: Vec<InstrumentId>,
    depth: BTreeMap<InstrumentId, u16>,
    counts: Arc<Observations>,
    replay: Option<ReplayRows>,
}

nautilus_actor!(Observer);

impl Observer {
    pub(crate) fn recording(ids: Vec<InstrumentId>, limit: u16) -> Self {
        let depth = ids.iter().map(|&id| (id, limit)).collect();
        Self::new(ids, Arc::new(Observations::default()), depth, None)
    }

    fn new(
        ids: Vec<InstrumentId>,
        counts: Arc<Observations>,
        depth: BTreeMap<InstrumentId, u16>,
        replay: Option<ReplayRows>,
    ) -> Self {
        Self {
            core: DataActorCore::new(DataActorConfig {
                log_events: false,
                log_commands: false,
                ..Default::default()
            }),
            ids,
            counts,
            depth,
            replay,
        }
    }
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
        if let Some(expected) = &mut self.replay {
            anyhow::ensure!(
                expected.trades.pop_front().is_some_and(|row| {
                    row == *trade
                        && row.price.precision == trade.price.precision
                        && row.size.precision == trade.size.precision
                }),
                "replay trade differs: {trade:?}"
            );
        }
        self.counts.trades.record(trade.ts_init);
        Ok(())
    }

    fn on_quote(&mut self, quote: &QuoteTick) -> anyhow::Result<()> {
        if let Some(expected) = &mut self.replay {
            anyhow::ensure!(
                expected.quotes.pop_front().is_some_and(|row| {
                    row == *quote
                        && row.bid_price.precision == quote.bid_price.precision
                        && row.bid_size.precision == quote.bid_size.precision
                }),
                "replay quote differs: {quote:?}"
            );
        }
        self.counts.quotes.record(quote.ts_init);
        Ok(())
    }

    fn on_book_deltas(&mut self, book: &OrderBookDeltas) -> anyhow::Result<()> {
        if let Some(expected) = &mut self.replay {
            anyhow::ensure!(
                expected
                    .books
                    .pop_front()
                    .is_some_and(|row| same_book(&row, book)),
                "replay book differs for {}",
                book.instrument_id
            );
        }
        self.counts
            .book_rows
            .fetch_add(u64::try_from(book.deltas.len())?, Ordering::Relaxed);
        self.counts.books.record(book.ts_init);
        Ok(())
    }
}

fn same_book(left: &OrderBookDeltas, right: &OrderBookDeltas) -> bool {
    left.instrument_id == right.instrument_id
        && left.ts_init == right.ts_init
        && left.ts_event == right.ts_event
        && left.deltas.len() == right.deltas.len()
        && left.deltas.iter().zip(&right.deltas).all(|(a, b)| {
            a == b
                && a.order.side == b.order.side
                && a.order.price == b.order.price
                && a.order.size == b.order.size
                && a.order.price.precision == b.order.price.precision
                && a.order.size.precision == b.order.size.precision
        })
}

pub(crate) fn fresh_directory(name: &str) -> anyhow::Result<()> {
    let path = Path::new(name);
    if let Some(parent) = path.parent().filter(|base| !base.as_os_str().is_empty()) {
        std::fs::create_dir_all(parent)?;
    }
    std::fs::create_dir(path)
        .with_context(|| format!("give a new catalog directory, could not create {name}"))
}

fn id_strings(ids: &[InstrumentId]) -> Vec<String> {
    ids.iter().map(ToString::to_string).collect()
}

fn parse_depth(value: &str) -> anyhow::Result<u16> {
    let limit = if value == "full" {
        0
    } else {
        value.parse::<u16>().context("invalid Ondo depth")?
    };
    anyhow::ensure!(
        limit <= MAX_BOOK_DEPTH,
        "Ondo depth must be 0..={MAX_BOOK_DEPTH} or full"
    );
    Ok(limit)
}

fn recording_args(
    args: &[&str],
) -> anyhow::Result<(OndoDataClientConfig, Option<Duration>, RecordingDepth)> {
    let mut config = OndoDataClientConfig::default();
    let mut duration = None;
    let mut depth = None;
    let mut ids = BTreeSet::new();
    let mut overrides = BTreeMap::new();
    let mut args = args.iter().copied();
    while let Some(arg) = args.next() {
        let (flag, value) = arg
            .split_once('=')
            .map_or((arg, None), |(flag, value)| (flag, Some(value)));
        match (flag, value) {
            ("--seconds", None) => {
                let seconds: u64 = args.next().context("missing Ondo duration")?.parse()?;
                anyhow::ensure!(seconds > 0, "Ondo duration must be positive");
                duration = Some(Duration::from_secs(seconds));
            }
            ("--depth", None) => depth = Some(config.book_depth),
            ("--depth", Some(value)) => depth = Some(parse_depth(value)?),
            ("--depth-for", Some(value)) => {
                let (market, limit) = value
                    .split_once(':')
                    .context("use --depth-for=SYMBOL:N or --depth-for=SYMBOL:full")?;
                let id = instrument_id(market)?;
                ids.insert(id);
                overrides.insert(id, parse_depth(limit)?);
            }
            ("--debug-frames", None) => config.debug_frames = true,
            _ => {
                ids.insert(instrument_id(arg)?);
            }
        }
    }
    if ids.is_empty() {
        ids.insert(instrument_id(DEFAULT_MARKET)?);
    }
    let depth_by_instrument: BTreeMap<_, _> = ids
        .into_iter()
        .map(|id| (id, overrides.get(&id).copied().or(depth)))
        .collect();
    let full = depth_by_instrument
        .values()
        .filter(|&&depth| depth == Some(0))
        .count();
    anyhow::ensure!(
        full <= config.max_full_depth_markets,
        "Ondo full depth supports {} subscribed markets with this configuration",
        config.max_full_depth_markets
    );
    if full > 0 {
        config.book_depth = 0;
    }
    Ok((
        config,
        duration,
        RecordingDepth {
            version: 1,
            depth_by_instrument,
        },
    ))
}

pub(crate) async fn record(catalog: &str, args: &[&str]) -> anyhow::Result<()> {
    let (config, duration, recording) = recording_args(args)?;
    let ids: Vec<_> = recording.depth_by_instrument.keys().copied().collect();
    let catalog = catalog.trim_end_matches('/');
    anyhow::ensure!(!catalog.is_empty(), "give a dedicated Ondo catalog path");
    let staging = format!("{catalog}.staging");
    anyhow::ensure!(
        !Path::new(&staging).exists(),
        "Ondo staging path already exists: {staging}"
    );
    fresh_directory(catalog)?;
    fresh_directory(&staging)?;
    let streaming = crate::record::streaming_config(catalog, Duration::from_mins(15), &staging)?;
    let logging = LoggerConfig {
        stdout_level: if config.debug_frames {
            LevelFilter::Debug
        } else {
            LevelFilter::Info
        },
        ..Default::default()
    };
    let mut node = LiveNode::builder(TraderId::from("ONDO-RECORDER-001"), Environment::Live)?
        .with_logging(logging)
        .with_delay_post_stop_secs(2)
        .with_streaming_config(streaming)
        .add_data_client(
            Some(ONDO_PERPS.to_owned()),
            Box::new(OndoDataClientFactory),
            Box::new(config),
        )?
        .build()?;
    let counts = Arc::new(Observations::default());
    node.add_actor(Observer::new(
        ids.clone(),
        Arc::clone(&counts),
        recording.subscriptions(),
        None,
    ))?;
    recording.write(catalog)?;
    let handle = node.handle();
    let stop = duration.map(|limit| {
        tokio::spawn(async move {
            tokio::time::sleep(limit).await;
            handle.stop();
        })
    });
    let run = node.run().await;
    if let Some(stop) = stop {
        stop.abort();
    }
    node.dispose();
    run?;
    anyhow::ensure!(
        crate::record::staged_files(Path::new(&staging))?.is_empty(),
        "Ondo staging holds unpromoted files"
    );
    verify_recording(catalog, &ids, &counts)
}

fn verify_recording(
    catalog_dir: &str,
    ids: &[InstrumentId],
    counts: &Observations,
) -> anyhow::Result<()> {
    let mut catalog = crate::open_catalog(catalog_dir);
    let definitions: HashSet<_> = catalog
        .query_instruments(None)?
        .iter()
        .map(Instrument::id)
        .collect();
    let ids_filter = Some(id_strings(ids));
    let trades = catalog.trade_ticks(ids_filter.clone(), None, None)?;
    let quotes = catalog.quote_ticks(ids_filter.clone(), None, None)?;
    let books = catalog.order_book_deltas(ids_filter, None, None)?;
    let quote_coverage: HashSet<_> = quotes.iter().map(|quote| quote.instrument_id).collect();
    anyhow::ensure!(
        ids.iter()
            .all(|id| definitions.contains(id) && quote_coverage.contains(id)),
        "Ondo catalog is missing instrument definitions or quotes"
    );
    anyhow::ensure!(
        !trades.is_empty()
            && u64::try_from(trades.len())? == counts.trades.count()
            && u64::try_from(quotes.len())? == counts.quotes.count()
            && u64::try_from(books.len())? == counts.book_rows.load(Ordering::Relaxed),
        "Ondo catalog counts differ from the live actor or contain no trades"
    );
    let batches = check_books(books)?;
    let depth = RecordingDepth::read(catalog_dir)?.context("missing recording depth manifest")?;
    depth.check(&batches)?;
    anyhow::ensure!(
        u64::try_from(batches.len())? == counts.books.count(),
        "Ondo snapshot count differs"
    );
    counts.trades.report("trades");
    counts.quotes.report("quotes");
    if !depth.subscriptions().is_empty() {
        counts.books.report("depth");
    }
    Ok(())
}

fn book_batches(venue: &str, rows: Vec<OrderBookDelta>) -> anyhow::Result<Vec<OrderBookDeltas>> {
    if venue == nt_dex_grvt::GRVT {
        return Ok(crate::grvt::check_books(rows)?.0);
    }
    check_books(rows)
}

fn check_books(rows: Vec<OrderBookDelta>) -> anyhow::Result<Vec<OrderBookDeltas>> {
    let mut pending = HashMap::<InstrumentId, Vec<OrderBookDelta>>::new();
    let mut books = HashMap::new();
    let mut result = Vec::new();
    for row in rows {
        let id = row.instrument_id;
        let batch = pending.entry(id).or_default();
        anyhow::ensure!(
            (row.action == BookAction::Clear) == batch.is_empty(),
            "invalid snapshot boundary"
        );
        batch.push(row);
        if row.flags & crate::F_LAST != 0 {
            let deltas = OrderBookDeltas::new_checked(id, std::mem::take(batch))?;
            let book = books
                .entry(id)
                .or_insert_with(|| OrderBook::new(id, BookType::L2_MBP));
            book.apply_deltas(&deltas)?;
            anyhow::ensure!(
                !matches!((book.best_bid_price(), book.best_ask_price()), (Some(bid), Some(ask)) if bid >= ask),
                "crossed snapshot for {id}"
            );
            result.push(deltas);
        }
    }
    anyhow::ensure!(
        pending.values().all(Vec::is_empty),
        "incomplete snapshot in catalog"
    );
    Ok(result)
}

fn day_bounds(day: &str) -> anyhow::Result<(UnixNanos, UnixNanos)> {
    let lo = iso8601_to_unix_nanos(&format!("{day}T00:00:00Z"))?;
    let hi = lo
        .checked_add(DurationNanos::new(DAY_NS))
        .context("UTC day exceeds timestamp range")?;
    Ok((lo, hi))
}

#[derive(Debug, Deserialize)]
struct CaptureRow {
    kind: String,
    source: String,
    status: Option<u16>,
    ts_recv_ns: u64,
    raw: Option<String>,
}

fn read_capture(path: &str) -> anyhow::Result<impl Iterator<Item = anyhow::Result<CaptureRow>>> {
    let file = File::open(path).with_context(|| format!("open Ondo capture {path}"))?;
    Ok(BufReader::new(file)
        .lines()
        .map(|line| Ok(serde_json::from_str(&line?)?)))
}

fn capture_instruments(path: &str) -> anyhow::Result<Vec<InstrumentAny>> {
    for row in read_capture(path)? {
        let row = row?;
        if row.kind == "rest" && row.source.ends_with("/v1/markets") && row.status == Some(200) {
            return parse::instruments(
                row.raw.context("missing Ondo market body")?.as_bytes(),
                row.ts_recv_ns.into(),
            );
        }
    }
    anyhow::bail!("Ondo capture has no successful /v1/markets response")
}

pub(crate) fn import_trades(
    catalog: &str,
    metadata: &str,
    capture: &str,
    market: &str,
    day: &str,
) -> anyhow::Result<()> {
    let (lo, hi) = day_bounds(day)?;
    let id = instrument_id(market)?;
    let definition = capture_instruments(metadata)?
        .into_iter()
        .find(|item| item.id() == id)
        .context("Ondo market missing from captured metadata")?;
    let InstrumentAny::CryptoPerpetual(instrument) = &definition else {
        anyhow::bail!("Ondo import expects a perpetual");
    };
    let spec = TickSpec::from(instrument);
    let mut ticks = Vec::new();
    let mut seen = HashSet::new();
    let mut last_cursor: Option<String> = None;
    let mut first_page = true;
    let mut latest = UnixNanos::default();
    let mut oldest = None;
    for row in read_capture(capture)? {
        let row = row?;
        if row.kind != "rest" {
            continue;
        }
        let url = Url::parse(&row.source)?;
        if url.path() != "/v1/perps/trades" {
            continue;
        }
        anyhow::ensure!(
            row.status == Some(200),
            "failed Ondo REST page in day capture"
        );
        let query: HashMap<_, _> = url.query_pairs().collect();
        anyhow::ensure!(
            query.get("market").is_some_and(|symbol| symbol == market),
            "wrong market in REST capture"
        );
        anyhow::ensure!(
            (first_page || last_cursor.is_some())
                && query.get("cursor").map(AsRef::as_ref) == last_cursor.as_deref(),
            "Ondo capture has a missing or out-of-order REST page"
        );
        first_page = false;
        let (page, cursor) = parse::rest_trades(
            row.raw.context("missing Ondo trade page body")?.as_bytes(),
            spec,
            row.ts_recv_ns.into(),
        )?;
        last_cursor = cursor;
        for mut tick in page {
            anyhow::ensure!(
                oldest.is_none_or(|time| tick.ts_event <= time),
                "Ondo history is not newest-first"
            );
            latest = latest.max(tick.ts_event);
            oldest = Some(tick.ts_event);
            anyhow::ensure!(
                seen.insert(tick.trade_id),
                "duplicate trade ID across captured Ondo pages"
            );
            if (lo..hi).contains(&tick.ts_event) {
                tick.ts_init = tick.ts_event;
                ticks.push(tick);
            }
        }
    }
    anyhow::ensure!(
        oldest.is_some_and(|time| time < lo) && latest >= hi && !ticks.is_empty(),
        "captured trade pages do not bracket the entire UTC day {day}"
    );
    ticks.reverse();
    fresh_directory(catalog)?;
    let mut db = crate::open_catalog(catalog);
    let count = ticks.len();
    db.write_instruments(vec![definition])?;
    db.write_data_enum(
        &ticks.iter().copied().map(Data::Trade).collect::<Vec<_>>(),
        None,
        None,
        None,
    )?;
    let stored = db.trade_ticks(Some(vec![id.to_string()]), None, None)?;
    anyhow::ensure!(
        stored == ticks,
        "Ondo catalog readback differs from captured trades"
    );
    println!("Imported and checked {count} Ondo trades for {id} on {day}");
    Ok(())
}

pub(crate) fn replay(dir: &str) -> anyhow::Result<()> {
    replay_venue(dir, ONDO_PERPS)
}

fn replay_engine(
    venue: &str,
    has_books: bool,
    instruments: &[InstrumentAny],
    data: Vec<Data>,
) -> anyhow::Result<BacktestEngine> {
    let mut engine = BacktestEngine::new(BacktestEngineConfig::builder().build())?;
    engine.add_venue(
        SimulatedVenueConfig::builder()
            .venue(Venue::new(venue))
            .oms_type(OmsType::Netting)
            .account_type(AccountType::Margin)
            .book_type(if has_books {
                BookType::L2_MBP
            } else {
                BookType::L1_MBP
            })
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

pub(crate) fn replay_venue(dir: &str, venue: &str) -> anyhow::Result<()> {
    let mut catalog = crate::open_catalog(dir);
    let trades = catalog.trade_ticks(None, None, None)?;
    let quotes = catalog.quote_ticks(None, None, None)?;
    let books = book_batches(venue, catalog.order_book_deltas(None, None, None)?)?;
    let reference = if venue == nt_dex_qfex::QFEX || venue == nt_dex_grvt::GRVT {
        crate::qfex::reference::read(&mut catalog)?
    } else {
        Vec::new()
    };
    let ids = trades
        .iter()
        .map(|trade| trade.instrument_id)
        .chain(quotes.iter().map(|quote| quote.instrument_id))
        .chain(books.iter().map(|book| book.instrument_id))
        .chain(reference.iter().map(Data::instrument_id))
        .collect::<BTreeSet<_>>();
    anyhow::ensure!(
        !ids.is_empty() && ids.iter().all(|id| id.venue.as_str() == venue),
        "catalog has no {venue} data or mixes venues"
    );
    let instruments: Vec<_> = catalog
        .query_instruments(None)?
        .into_iter()
        .filter(|item| ids.contains(&item.id()))
        .collect();
    anyhow::ensure!(
        instruments.len() == ids.len(),
        "missing {venue} instrument definitions"
    );
    let reference_actor = (!reference.is_empty()).then(|| {
        crate::qfex::reference::ReferenceFeeds::replay(ids.iter().copied().collect(), &reference)
    });
    let reference_count = u64::try_from(reference.len())?;
    let data: Vec<_> = trades
        .iter()
        .copied()
        .map(Data::Trade)
        .chain(quotes.iter().copied().map(Data::Quote))
        .chain(
            books
                .iter()
                .cloned()
                .map(|book| Data::BookDeltas(Box::new(book))),
        )
        .chain(reference)
        .collect();
    let mut engine = replay_engine(venue, !books.is_empty(), &instruments, data)?;
    let counts = Arc::new(Observations::default());
    let wanted = (
        u64::try_from(trades.len())?,
        u64::try_from(quotes.len())?,
        u64::try_from(books.len())?,
    );
    let depth = if venue == ONDO_PERPS
        && let Some(recording) = RecordingDepth::read(dir)?
    {
        recording.check(&books)?;
        recording.subscriptions()
    } else {
        books.iter().map(|book| (book.instrument_id, 0)).collect()
    };
    engine.add_actor(Observer::new(
        ids.into_iter().collect(),
        Arc::clone(&counts),
        depth,
        Some(ReplayRows {
            trades: trades.into(),
            quotes: quotes.into(),
            books: books.into(),
        }),
    ))?;
    let verified = if let Some((actor, verified)) = reference_actor {
        engine.add_actor(actor)?;
        Some(verified)
    } else {
        None
    };
    engine.run(None, None, None, false)?;
    if let Some(verified) = verified {
        anyhow::ensure!(
            verified.load(Ordering::Relaxed) == reference_count,
            "missing QFEX reference deliveries"
        );
    }
    let delivered = (
        counts.trades.count(),
        counts.quotes.count(),
        counts.books.count(),
    );
    anyhow::ensure!(
        delivered == wanted,
        "{venue} replay delivered {delivered:?}, expected {wanted:?}"
    );
    log::info!(
        "Replayed {} trades, {} quotes and {} snapshots through the backtest",
        wanted.0,
        wanted.1,
        wanted.2
    );
    Ok(())
}
