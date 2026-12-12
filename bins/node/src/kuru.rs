//! Kuru spot recording, evidence verification, bounded backtest replay and REST reconciliation.
//! Bus taps on `*` count books, trades and quotes through shutdown. Only a verified catalog
//! receives `kuru-evidence.json`: requested instruments, required streams, counts and economic
//! digests including event and receive timestamps. Books use ordered batch digests; trades and
//! quotes use order-independent sums of row hashes. Replay verifies the catalog and backtest
//! deliveries in 15-minute receive-time windows, rebuilding snapshot-led books with `F_LAST`.
//! Reconciliation checks every complete UTC minute of the recording's book coverage (first to
//! last book event across all markets, since a quiet market's stream stays live) against REST
//! trades and quote-volume candles. Recorded trades must equal REST trades exactly (trade id,
//! price, size, side and time). Missing candles fail; synthetic carry-forward candles mean no
//! trades. A traded candle must carry the exact high and low trade prices, and its quote volume must lie
//! within 0.0001 quote units per trade of the trades' price times size: the venue aggregates
//! settled per-fill quote amounts, not reported price times size. On 2026-12-11 that differed
//! in 29 of 83 minutes, by at most 0.000099996 per trade.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    num::NonZeroUsize,
    path::Path,
    sync::{Arc, Mutex},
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
    msgbus::{
        MStr, TypedHandler, subscribe_book_deltas, subscribe_quotes, subscribe_trades,
        unsubscribe_book_deltas, unsubscribe_quotes, unsubscribe_trades,
    },
    nautilus_actor,
};
use nautilus_core::{UnixNanos, datetime::NANOSECONDS_IN_MINUTE};
use nautilus_execution::models::fee::{FeeModelAny, MakerTakerFeeModel};
use nautilus_live::node::LiveNode;
use nautilus_model::{
    data::{
        Data, DataBatch, NautilusDataType, OrderBookDelta, OrderBookDeltas, QuoteTick, TradeTick,
    },
    enums::{AccountType, AggressorSide, BookAction, BookType, OmsType, OrderSide},
    identifiers::{ActorId, ClientId, InstrumentId, TraderId, Venue},
    instruments::{Instrument, InstrumentAny},
    orderbook::OrderBook,
    types::{Currency, Money, Price},
};
use nautilus_persistence::{
    backend::parquet::catalog::ParquetDataCatalog,
    catalog::{traits::CatalogReader, types::CatalogQuery},
};
use nt_dex_kuru::{
    KURU, MarketSpec, config::KuruDataClientConfig, factories::KuruDataClientFactory,
    http::KuruHttpClient, instrument_id,
};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

const DEFAULT_SYMBOLS: [&str; 1] = ["WETHUSDC"];
const EVIDENCE: &str = "kuru-evidence.json";
const FAILED_EVIDENCE: &str = "kuru-evidence.failed.json";
const FNV_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
const FNV_PRIME: u64 = 0x0100_0000_01b3;
const SCAN_CHUNK_ROWS: usize = 10_000;
const REPLAY_WINDOW_NS: u64 = 15 * NANOSECONDS_IN_MINUTE;
const REQUIRED: [Stream; 2] = [Stream::Books, Stream::Quotes];

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Stream {
    Books,
    Trades,
    Quotes,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
struct Rows {
    rows: u64,
    digest: u64,
}

impl Rows {
    fn add(&mut self, hash: u64) {
        self.rows = self.rows.saturating_add(1);
        self.digest = self.digest.wrapping_add(hash);
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
struct Books {
    rows: u64,
    batches: u64,
    digest: u64,
    first_ns: u64,
    last_ns: u64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
struct Counts {
    trades: Rows,
    quotes: Rows,
    books: Books,
}

impl Counts {
    fn rows(&self, stream: Stream) -> u64 {
        match stream {
            Stream::Books => self.books.batches,
            Stream::Trades => self.trades.rows,
            Stream::Quotes => self.quotes.rows,
        }
    }

    fn add_trade(&mut self, row: &TradeTick) {
        let side: u8 = match row.aggressor_side {
            AggressorSide::NoAggressor => 0,
            AggressorSide::Buy => 1,
            AggressorSide::Sell => 2,
        };
        let id = row.trade_id.as_str().as_bytes();
        let mut hash = fixed(
            FNV_OFFSET,
            row.price.raw().to_le_bytes(),
            row.price.precision,
        );
        hash = fixed(hash, row.size.raw().to_le_bytes(), row.size.precision);
        hash = fold(hash, &[side]);
        hash = fold(
            hash,
            &u64::try_from(id.len()).unwrap_or(u64::MAX).to_le_bytes(),
        );
        hash = fold(hash, id);
        self.trades.add(times(hash, row.ts_event, row.ts_init));
    }

    fn add_quote(&mut self, row: &QuoteTick) {
        let mut hash = fixed(
            FNV_OFFSET,
            row.bid_price.raw().to_le_bytes(),
            row.bid_price.precision,
        );
        hash = fixed(
            hash,
            row.ask_price.raw().to_le_bytes(),
            row.ask_price.precision,
        );
        hash = fixed(
            hash,
            row.bid_size.raw().to_le_bytes(),
            row.bid_size.precision,
        );
        hash = fixed(
            hash,
            row.ask_size.raw().to_le_bytes(),
            row.ask_size.precision,
        );
        self.quotes.add(times(hash, row.ts_event, row.ts_init));
    }

    fn add_batch(&mut self, batch: &OrderBookDeltas) {
        let books = &mut self.books;
        if books.batches == 0 {
            books.digest = FNV_OFFSET;
            books.first_ns = batch.ts_init.as_u64();
        }
        let mut hash = fold(books.digest, &batch.sequence.to_le_bytes());
        hash = times(hash, batch.ts_event, batch.ts_init);
        for delta in &batch.deltas {
            let action: u8 = match delta.action {
                BookAction::Add => 1,
                BookAction::Update => 2,
                BookAction::Delete => 3,
                BookAction::Clear => 4,
            };
            let side: u8 = match delta.order.side {
                Some(OrderSide::Buy) => 1,
                Some(OrderSide::Sell) => 2,
                None => 0,
            };
            hash = fold(hash, &[action, side, delta.flags]);
            if delta.action == BookAction::Clear {
                continue;
            }
            let order = &delta.order;
            hash = fixed(hash, order.price.raw().to_le_bytes(), order.price.precision);
            hash = fixed(hash, order.size.raw().to_le_bytes(), order.size.precision);
            hash = times(hash, delta.ts_event, delta.ts_init);
        }
        books.digest = hash;
        books.batches = books.batches.saturating_add(1);
        books.rows = books
            .rows
            .saturating_add(u64::try_from(batch.deltas.len()).unwrap_or(u64::MAX));
        books.first_ns = books.first_ns.min(batch.ts_init.as_u64());
        books.last_ns = books.last_ns.max(batch.ts_init.as_u64());
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Evidence {
    instruments: BTreeSet<InstrumentId>,
    required: Vec<Stream>,
    counts: BTreeMap<InstrumentId, Counts>,
}

impl Evidence {
    fn new(instruments: BTreeSet<InstrumentId>) -> Self {
        Self {
            instruments,
            required: REQUIRED.to_vec(),
            counts: BTreeMap::new(),
        }
    }

    fn read(dir: &str) -> anyhow::Result<Self> {
        let path = Path::new(dir).join(EVIDENCE);
        let bytes = std::fs::read(&path).with_context(|| {
            format!(
                "missing {}; record with record-kuru (a recording that failed its checks \
                 leaves {FAILED_EVIDENCE} instead)",
                path.display()
            )
        })?;
        serde_json::from_slice(&bytes)
            .with_context(|| format!("{} is not KURU recording evidence", path.display()))
    }
}

fn fold(hash: u64, bytes: &[u8]) -> u64 {
    bytes
        .iter()
        .fold(hash, |h, &b| (h ^ u64::from(b)).wrapping_mul(FNV_PRIME))
}

fn fixed<const N: usize>(hash: u64, raw: [u8; N], precision: u8) -> u64 {
    fold(fold(hash, &raw), &[precision])
}

fn times(hash: u64, ts_event: UnixNanos, ts_init: UnixNanos) -> u64 {
    fold(
        fold(hash, &ts_event.as_u64().to_le_bytes()),
        &ts_init.as_u64().to_le_bytes(),
    )
}

type Live = Arc<Mutex<BTreeMap<InstrumentId, Counts>>>;

fn tap<T: 'static>(
    live: &Live,
    id: impl Fn(&T) -> InstrumentId + 'static,
    add: impl Fn(&mut Counts, &T) + 'static,
) -> TypedHandler<T> {
    let live = Arc::clone(live);
    TypedHandler::from(move |value: &T| match live.lock() {
        Ok(mut counts) => add(counts.entry(id(value)).or_default(), value),
        Err(_) => log::error!("KURU evidence lock poisoned"),
    })
}

struct Taps {
    trades: TypedHandler<TradeTick>,
    quotes: TypedHandler<QuoteTick>,
    deltas: TypedHandler<OrderBookDeltas>,
}

impl std::fmt::Debug for Taps {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Taps")
    }
}

impl Taps {
    fn subscribe(live: &Live) -> Self {
        let taps = Self {
            trades: tap(live, |v: &TradeTick| v.instrument_id, Counts::add_trade),
            quotes: tap(live, |v: &QuoteTick| v.instrument_id, Counts::add_quote),
            deltas: tap(
                live,
                |v: &OrderBookDeltas| v.instrument_id,
                Counts::add_batch,
            ),
        };
        let all = MStr::pattern("*");
        subscribe_trades(all, taps.trades.clone(), None);
        subscribe_quotes(all, taps.quotes.clone(), None);
        subscribe_book_deltas(all, taps.deltas.clone(), None);
        taps
    }

    fn unsubscribe(&self) {
        let all = MStr::pattern("*");
        unsubscribe_trades(all, &self.trades);
        unsubscribe_quotes(all, &self.quotes);
        unsubscribe_book_deltas(all, &self.deltas);
    }
}

#[derive(Debug)]
struct Recorder {
    core: DataActorCore,
    ids: Vec<InstrumentId>,
    live: Live,
    taps: Option<Taps>,
}

nautilus_actor!(Recorder);

impl Recorder {
    fn new(ids: Vec<InstrumentId>, live: Live) -> Self {
        Self {
            core: DataActorCore::new(DataActorConfig {
                actor_id: Some(ActorId::from("KURU-RECORDER")),
                log_events: false,
                log_commands: false,
            }),
            ids,
            live,
            taps: None,
        }
    }
}

impl DataActor for Recorder {
    fn on_start(&mut self) -> anyhow::Result<()> {
        if self.taps.is_none() {
            self.taps = Some(Taps::subscribe(&self.live));
        }
        let client = Some(ClientId::new(KURU));
        let ids = self.ids.clone();
        self.subscribe_trades(ids.clone(), client, None);
        self.subscribe_quotes(ids.clone(), client, None);
        self.subscribe_book_deltas(
            ids.clone(),
            BookType::L2_MBP,
            None::<NonZeroUsize>,
            client,
            true,
            None,
        );
        Ok(())
    }

    fn on_stop(&mut self) -> anyhow::Result<()> {
        let client = Some(ClientId::new(KURU));
        let ids = self.ids.clone();
        self.unsubscribe_trades(ids.clone(), client, None);
        self.unsubscribe_quotes(ids.clone(), client, None);
        self.unsubscribe_book_deltas(ids.clone(), client, None);
        Ok(())
    }

    fn on_dispose(&mut self) -> anyhow::Result<()> {
        if let Some(taps) = self.taps.take() {
            taps.unsubscribe();
        }
        Ok(())
    }
}

#[derive(Debug, Default)]
struct BookCheck {
    pending: Vec<OrderBookDelta>,
    book: Option<OrderBook>,
    last: Option<u64>,
    batches: usize,
    snapshots: usize,
    crossed: usize,
}

impl BookCheck {
    fn frame(&mut self, row: OrderBookDelta) -> anyhow::Result<Option<OrderBookDeltas>> {
        let id = row.instrument_id;
        anyhow::ensure!(
            self.pending.is_empty() || row.action != BookAction::Clear,
            "Clear inside a KURU batch for {id}"
        );
        anyhow::ensure!(
            self.pending
                .first()
                .is_none_or(|first| first.sequence == row.sequence),
            "mixed sequences inside a KURU batch for {id}"
        );
        self.pending.push(row);
        if row.flags & crate::F_LAST == 0 {
            return Ok(None);
        }
        let deltas = OrderBookDeltas::new_checked(id, std::mem::take(&mut self.pending))?;
        let snapshot = deltas
            .deltas
            .first()
            .is_some_and(|delta| delta.action == BookAction::Clear);
        anyhow::ensure!(
            snapshot || self.batches > 0,
            "KURU update before the first snapshot for {id}"
        );
        anyhow::ensure!(
            self.last
                .is_none_or(|previous| previous < deltas.sequence
                    || (snapshot && previous == deltas.sequence)),
            "KURU book sequence did not increase for {id} at {}",
            deltas.sequence
        );
        self.last = Some(deltas.sequence);
        self.batches = self.batches.saturating_add(1);
        if snapshot {
            self.snapshots = self.snapshots.saturating_add(1);
        }
        Ok(Some(deltas))
    }

    fn rebuild(&mut self, deltas: &OrderBookDeltas) -> anyhow::Result<()> {
        let book = self
            .book
            .get_or_insert_with(|| OrderBook::new(deltas.instrument_id, BookType::L2_MBP));
        book.apply_deltas(deltas)?;
        if let (Some(bid), Some(ask)) = (book.best_bid_price(), book.best_ask_price())
            && bid >= ask
        {
            self.crossed = self.crossed.saturating_add(1);
        }
        Ok(())
    }
}

fn finish_books(checks: HashMap<InstrumentId, BookCheck>) -> anyhow::Result<()> {
    anyhow::ensure!(
        checks.values().all(|check| check.pending.is_empty()),
        "incomplete KURU batch in catalog"
    );
    let checks: BTreeMap<_, _> = checks
        .into_iter()
        .filter(|(_, check)| check.book.is_some())
        .collect();
    for (id, check) in &checks {
        log::info!(
            "KURU {id}: {} book batches, {} snapshots, {} crossed",
            check.batches,
            check.snapshots,
            check.crossed
        );
    }
    let crossed: usize = checks.values().map(|check| check.crossed).sum();
    anyhow::ensure!(crossed == 0, "{crossed} crossed KURU book states");
    Ok(())
}

#[derive(Debug, Default)]
struct Scan {
    counts: BTreeMap<InstrumentId, Counts>,
    trades: Vec<TradeTick>,
    span: Option<Span>,
}

fn widen(span: &mut Option<Span>, ts: UnixNanos) {
    *span = Some(span.map_or((ts, ts), |(first, last)| (first.min(ts), last.max(ts))));
}

fn scan(dir: &str, chunk_rows: usize, keep_trades: bool) -> anyhow::Result<Scan> {
    let mut catalog = crate::open_catalog(dir);
    let mut result = Scan::default();
    let mut books = HashMap::<InstrumentId, BookCheck>::new();
    for data_type in [
        NautilusDataType::TradeTick,
        NautilusDataType::QuoteTick,
        NautilusDataType::OrderBookDelta,
    ] {
        let query = CatalogQuery::new(data_type.clone());
        let mut session = catalog.query_batch_session(&query, Some(chunk_rows))?;
        while let Some(chunk) = session.next_batch()? {
            let (counts, span) = (&mut result.counts, &mut result.span);
            match chunk {
                DataBatch::Trade(rows) => {
                    for row in rows.iter() {
                        counts.entry(row.instrument_id).or_default().add_trade(row);
                        widen(span, row.ts_init);
                    }
                    if keep_trades {
                        result.trades.extend_from_slice(&rows);
                    }
                }
                DataBatch::Quote(rows) => {
                    for row in rows.iter() {
                        counts.entry(row.instrument_id).or_default().add_quote(row);
                        widen(span, row.ts_init);
                    }
                }
                DataBatch::BookDelta(rows) => {
                    for &row in rows.iter() {
                        let id = row.instrument_id;
                        widen(span, row.ts_init);
                        let check = books.entry(id).or_default();
                        if let Some(batch) = check.frame(row)? {
                            check.rebuild(&batch)?;
                            counts.entry(id).or_default().add_batch(&batch);
                        }
                    }
                }
                _ => anyhow::bail!("KURU catalog query for {data_type} returned another type"),
            }
        }
    }
    finish_books(books)?;
    Ok(result)
}

fn verify(evidence: &Evidence, catalog: &BTreeMap<InstrumentId, Counts>) -> anyhow::Result<()> {
    anyhow::ensure!(
        evidence.required == REQUIRED,
        "KURU evidence requires {:?}, expected {REQUIRED:?}",
        evidence.required
    );
    anyhow::ensure!(
        !evidence.instruments.is_empty(),
        "KURU evidence names no instruments"
    );
    let mut problems = Vec::new();
    for id in &evidence.instruments {
        let counts = evidence.counts.get(id).cloned().unwrap_or_default();
        let missing: Vec<_> = evidence
            .required
            .iter()
            .filter(|&&stream| counts.rows(stream) == 0)
            .collect();
        if !missing.is_empty() {
            problems.push(format!("{id}: no live {missing:?}"));
        }
        if counts.trades.rows == 0 {
            log::warn!("KURU recorded no trades for {id}");
        }
    }
    for id in evidence
        .counts
        .keys()
        .chain(catalog.keys())
        .collect::<BTreeSet<_>>()
    {
        if !evidence.instruments.contains(id) {
            problems.push(format!("{id}: not a recorded instrument"));
        }
        let (live, stored) = (
            evidence.counts.get(id).cloned().unwrap_or_default(),
            catalog.get(id).cloned().unwrap_or_default(),
        );
        if live != stored {
            problems.push(format!("{id}: live {live:?} catalog {stored:?}"));
        }
    }
    anyhow::ensure!(
        problems.is_empty(),
        "KURU catalog does not match a complete recording:\n{}",
        problems.join("\n")
    );
    Ok(())
}

fn verify_catalog(dir: &str, evidence: &Evidence, keep_trades: bool) -> anyhow::Result<Scan> {
    let catalog = scan(dir, SCAN_CHUNK_ROWS, keep_trades)?;
    verify(evidence, &catalog.counts)?;
    Ok(catalog)
}

fn finish_recording(dir: &str, evidence: &Evidence) -> anyhow::Result<()> {
    let result = verify_catalog(dir, evidence, false);
    let name = if result.is_ok() {
        EVIDENCE
    } else {
        FAILED_EVIDENCE
    };
    std::fs::write(
        Path::new(dir).join(name),
        serde_json::to_vec_pretty(evidence)?,
    )?;
    result?;
    log::info!(
        "KURU catalog matches the live evidence: {:?}",
        evidence.counts
    );
    Ok(())
}

async fn record_options(
    args: &[&str],
) -> anyhow::Result<(
    BTreeSet<InstrumentId>,
    KuruDataClientConfig,
    Option<Duration>,
)> {
    let mut args = args.iter().copied();
    let mut ids = BTreeSet::new();
    let config = KuruDataClientConfig {
        markets_per_connection: 4,
        ..KuruDataClientConfig::default()
    };
    let mut all = false;
    let mut duration = None;
    while let Some(arg) = args.next() {
        match arg {
            "--seconds" => {
                let secs = args
                    .next()
                    .context("--seconds requires a duration")?
                    .parse()?;
                anyhow::ensure!(
                    secs > 0 && duration.is_none(),
                    "supply one positive duration"
                );
                duration = Some(Duration::from_secs(secs));
            }
            "--minutes" => {
                let minutes: u64 = args
                    .next()
                    .context("--minutes requires a duration")?
                    .parse()?;
                anyhow::ensure!(
                    minutes > 0 && duration.is_none(),
                    "supply one positive duration"
                );
                duration = Some(Duration::from_secs(
                    minutes.checked_mul(60).context("duration overflow")?,
                ));
            }
            "--all" => all = true,
            flag if flag.starts_with("--") => anyhow::bail!("unknown option {flag}"),
            symbol => {
                ids.insert(instrument_id(symbol)?);
            }
        }
    }
    anyhow::ensure!(
        !all || ids.is_empty(),
        "--all cannot be combined with symbols"
    );
    if all {
        let http = KuruHttpClient::new(
            &config.url_data,
            &config.url_gateway,
            config.io_timeout_secs,
        )?;
        ids.extend(
            http.markets()
                .await?
                .into_iter()
                .map(|listing| listing.spec.id),
        );
    }
    if ids.is_empty() {
        for symbol in DEFAULT_SYMBOLS {
            ids.insert(instrument_id(symbol)?);
        }
    }
    Ok((ids, config, duration))
}

pub(crate) async fn record(dir: &str, args: &[&str]) -> anyhow::Result<()> {
    let (ids, config, duration) = record_options(args).await?;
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
    let mut node = LiveNode::builder(TraderId::from("KURU-RECORDER-001"), Environment::Live)?
        .with_logging(logging)
        .with_delay_post_stop_secs(2)
        .with_streaming_config(streaming)
        .add_data_client(
            Some(KURU.to_owned()),
            Box::new(KuruDataClientFactory),
            Box::new(config),
        )?
        .build()?;
    let live = Arc::new(Mutex::new(BTreeMap::new()));
    node.add_actor(Recorder::new(
        ids.iter().copied().collect(),
        Arc::clone(&live),
    ))?;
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
        "unpromoted KURU files"
    );
    let mut evidence = Evidence::new(ids);
    evidence.counts = live
        .lock()
        .map_err(|_| anyhow::anyhow!("KURU evidence lock poisoned"))?
        .clone();
    finish_recording(dir, &evidence)
}

type Span = (UnixNanos, UnixNanos);

fn verify_replay(dir: &str) -> anyhow::Result<(Evidence, Span)> {
    let evidence = Evidence::read(dir)?;
    let scanned = verify_catalog(dir, &evidence, false)?;
    Ok((evidence, scanned.span.context("empty KURU catalog")?))
}

fn window(
    catalog: &mut ParquetDataCatalog,
    (from, to): (UnixNanos, UnixNanos),
    books: &mut HashMap<InstrumentId, BookCheck>,
) -> anyhow::Result<Vec<Data>> {
    let mut data = Vec::new();
    for data_type in [
        NautilusDataType::TradeTick,
        NautilusDataType::QuoteTick,
        NautilusDataType::OrderBookDelta,
    ] {
        let mut query = CatalogQuery::new(data_type.clone());
        query.start = Some(from);
        query.end = Some(to);
        let mut session = catalog.query_batch_session(&query, Some(SCAN_CHUNK_ROWS))?;
        while let Some(chunk) = session.next_batch()? {
            match chunk {
                DataBatch::Trade(rows) => data.extend(rows.iter().copied().map(Data::Trade)),
                DataBatch::Quote(rows) => data.extend(rows.iter().copied().map(Data::Quote)),
                DataBatch::BookDelta(rows) => {
                    for &row in rows.iter() {
                        let check = books.entry(row.instrument_id).or_default();
                        if let Some(batch) = check.frame(row)? {
                            data.push(Data::BookDeltas(Box::new(batch)));
                        }
                    }
                }
                _ => anyhow::bail!("KURU catalog query for {data_type} returned another type"),
            }
        }
    }
    Ok(data)
}

fn replay_engine(instruments: &[InstrumentAny]) -> anyhow::Result<BacktestEngine> {
    let mut engine = BacktestEngine::new(BacktestEngineConfig::builder().build())?;
    engine.add_venue(
        SimulatedVenueConfig::builder()
            .venue(Venue::new(KURU))
            .oms_type(OmsType::Netting)
            .account_type(AccountType::Cash)
            .book_type(BookType::L2_MBP)
            .starting_balances(vec![Money::new(1_000_000.0, Currency::USD())])
            .fee_model(FeeModelAny::MakerTaker(MakerTakerFeeModel::zero()).into())
            .trade_execution(false)
            .build()?,
    )?;
    for instrument in instruments {
        engine.add_instrument(instrument)?;
    }
    Ok(engine)
}

pub(crate) fn replay(dir: &str) -> anyhow::Result<()> {
    let (evidence, (first, last)) = verify_replay(dir)?;
    let mut catalog = crate::open_catalog(dir);
    let instruments: Vec<_> = catalog
        .query_instruments(None)?
        .into_iter()
        .filter(|item| evidence.instruments.contains(&item.id()))
        .collect();
    anyhow::ensure!(
        instruments
            .iter()
            .map(Instrument::id)
            .collect::<BTreeSet<_>>()
            == evidence.instruments,
        "missing KURU instrument definitions"
    );
    let mut initial = BTreeMap::new();
    let mut revisions = Vec::new();
    let mut instruments = instruments;
    instruments.sort_by_key(Instrument::ts_init);
    for instrument in instruments {
        if let std::collections::btree_map::Entry::Vacant(entry) = initial.entry(instrument.id()) {
            entry.insert(instrument);
        } else {
            revisions.push(instrument);
        }
    }
    let mut revisions = revisions.into_iter().peekable();
    let mut engine = replay_engine(&initial.into_values().collect::<Vec<_>>())?;
    let delivered = Live::default();
    engine.add_actor(Recorder::new(
        evidence.instruments.iter().copied().collect(),
        Arc::clone(&delivered),
    ))?;
    let mut books = HashMap::new();
    let mut from = first.as_u64();
    while from <= last.as_u64() {
        let to = from.saturating_add(REPLAY_WINDOW_NS - 1).min(last.as_u64());
        let mut data = Vec::new();
        while revisions
            .peek()
            .is_some_and(|instrument| instrument.ts_init().as_u64() <= to)
        {
            if let Some(instrument) = revisions.next() {
                data.push(Data::Instrument(Box::new(instrument)));
            }
        }
        data.extend(window(&mut catalog, (from.into(), to.into()), &mut books)?);
        if !data.is_empty() {
            engine.add_data(data, None, true, true)?;
            engine.run(None, None, None, true)?;
            engine.clear_data();
        }
        from = to.saturating_add(1);
        if to == u64::MAX {
            break;
        }
    }
    engine.end()?;
    finish_books(books)?;
    let delivered = delivered
        .lock()
        .map_err(|_| anyhow::anyhow!("KURU evidence lock poisoned"))?
        .clone();
    verify(&evidence, &delivered).context("KURU backtest delivered other data than the catalog")?;
    let total = |pick: fn(&Counts) -> u64| delivered.values().map(pick).sum::<u64>();
    log::info!(
        "Replayed {} trades, {} quotes, {} book batches through a streaming backtest",
        total(|c| c.trades.rows),
        total(|c| c.quotes.rows),
        total(|c| c.books.batches),
    );
    Ok(())
}

fn complete_minutes(books: Books) -> anyhow::Result<std::ops::Range<u64>> {
    let start = books.first_ns.div_ceil(NANOSECONDS_IN_MINUTE);
    let end = books.last_ns / NANOSECONDS_IN_MINUTE;
    anyhow::ensure!(start < end, "recording has no complete UTC minute");
    Ok(start..end)
}

const VOLUME_TOLERANCE_PER_TRADE: Decimal = Decimal::from_parts(1, 0, 0, false, 4);

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Minute {
    count: u64,
    quote_volume: Decimal,
    high: Option<Price>,
    low: Option<Price>,
}

impl Minute {
    fn agrees_with(&self, candle: &nt_dex_kuru::http::Candle) -> bool {
        if candle.synthetic || self.count == 0 {
            return self.count == 0 && candle.quote_volume.is_zero();
        }
        let tolerance = Decimal::from(self.count).saturating_mul(VOLUME_TOLERANCE_PER_TRADE);
        self.high == Some(candle.high)
            && self.low == Some(candle.low)
            && candle
                .quote_volume
                .checked_sub(self.quote_volume)
                .is_some_and(|difference| difference.abs() < tolerance)
    }
}

fn compare_trades<'a>(
    recorded: impl Iterator<Item = &'a TradeTick>,
    rest: impl Iterator<Item = &'a TradeTick>,
) -> anyhow::Result<()> {
    fn keyed<'a>(
        trades: impl Iterator<Item = &'a TradeTick>,
    ) -> anyhow::Result<BTreeMap<String, String>> {
        let mut out = BTreeMap::new();
        for tick in trades {
            let key = tick.trade_id.to_string();
            anyhow::ensure!(!out.contains_key(&key), "duplicate trade {key}");
            out.insert(
                key,
                format!(
                    "{}|{}|{}|{}",
                    tick.price, tick.size, tick.aggressor_side, tick.ts_event
                ),
            );
        }
        Ok(out)
    }
    let recorded = keyed(recorded)?;
    let rest = keyed(rest)?;
    anyhow::ensure!(
        recorded == rest,
        "recorded trade tuples differ from REST: catalog {recorded:?}, REST {rest:?}"
    );
    Ok(())
}

fn trade_minutes<'a>(
    trades: impl Iterator<Item = &'a TradeTick>,
) -> anyhow::Result<BTreeMap<u64, Minute>> {
    let mut minutes = BTreeMap::<u64, Minute>::new();
    let mut ids = BTreeSet::new();
    for trade in trades {
        anyhow::ensure!(
            ids.insert(trade.trade_id),
            "duplicate trade {}",
            trade.trade_id
        );
        let volume = trade
            .price
            .as_decimal()
            .checked_mul(trade.size.as_decimal())
            .context("trade quote volume overflow")?;
        let entry = minutes
            .entry(trade.ts_event.as_u64() / NANOSECONDS_IN_MINUTE)
            .or_default();
        entry.count = entry.count.checked_add(1).context("trade count overflow")?;
        entry.quote_volume = entry
            .quote_volume
            .checked_add(volume)
            .context("minute volume overflow")?;
        entry.high = Some(entry.high.map_or(trade.price, |high| high.max(trade.price)));
        entry.low = Some(entry.low.map_or(trade.price, |low| low.min(trade.price)));
    }
    Ok(minutes)
}

fn compare_minutes(
    minutes: std::ops::Range<u64>,
    recorded: &BTreeMap<u64, Minute>,
    rest: &BTreeMap<u64, Minute>,
    candles: &[nt_dex_kuru::http::Candle],
) -> anyhow::Result<usize> {
    let mut by_minute = BTreeMap::new();
    for candle in candles {
        let minute = candle.open_time / 60;
        anyhow::ensure!(
            by_minute.insert(minute, candle).is_none(),
            "duplicate candle {minute}"
        );
    }
    let mut differences = 0_usize;
    for minute in minutes {
        let ours = recorded.get(&minute).copied().unwrap_or_default();
        let theirs = rest.get(&minute).copied().unwrap_or_default();
        let candle = by_minute.get(&minute);
        let matches = ours == theirs && candle.is_some_and(|c| ours.agrees_with(c));
        if !matches {
            differences = differences.saturating_add(1);
            println!(
                "    minute {minute}: catalog {ours:?}, REST trades {theirs:?}, candle {candle:?}"
            );
        }
    }
    Ok(differences)
}

async fn reconcile_market(
    http: &KuruHttpClient,
    spec: &MarketSpec,
    books: Books,
    trades: &[TradeTick],
) -> anyhow::Result<usize> {
    let minutes = complete_minutes(books)?;
    let from_secs = minutes.start.checked_mul(60).context("minute overflow")?;
    let to_secs = minutes
        .end
        .checked_mul(60)
        .context("minute overflow")?
        .saturating_sub(1);
    let from = UnixNanos::from(
        from_secs
            .checked_mul(1_000_000_000)
            .context("time overflow")?,
    );
    let to = UnixNanos::from(
        to_secs
            .checked_mul(1_000_000_000)
            .context("time overflow")?,
    );
    let (rest, candles) = tokio::try_join!(
        http.trades(spec, Some(from), Some(to), None),
        http.candles(spec, from_secs, to_secs),
    )?;
    compare_trades(
        trades.iter().filter(|trade| {
            trade.instrument_id == spec.id && (from..=to).contains(&trade.ts_event)
        }),
        rest.iter()
            .filter(|trade| (from..=to).contains(&trade.ts_event)),
    )?;
    let recorded =
        trade_minutes(trades.iter().filter(|trade| {
            trade.instrument_id == spec.id && (from..=to).contains(&trade.ts_event)
        }))?;
    let rest = trade_minutes(
        rest.iter()
            .filter(|trade| (from..=to).contains(&trade.ts_event)),
    )?;
    let differences = compare_minutes(minutes.clone(), &recorded, &rest, &candles)?;
    println!(
        "  {}: {} complete UTC minutes, catalog {} trades / {} quote volume, REST {} trades / {} quote volume, {} candles, {differences} differences",
        spec.id,
        minutes.end.saturating_sub(minutes.start),
        recorded.values().map(|m| m.count).sum::<u64>(),
        recorded.values().map(|m| m.quote_volume).sum::<Decimal>(),
        rest.values().map(|m| m.count).sum::<u64>(),
        rest.values().map(|m| m.quote_volume).sum::<Decimal>(),
        candles.len()
    );
    Ok(differences)
}

pub(crate) async fn reconcile(dir: &str) -> anyhow::Result<()> {
    let evidence = Evidence::read(dir)?;
    let trades = verify_catalog(dir, &evidence, true)?.trades;
    let config = KuruDataClientConfig::default();
    let http = KuruHttpClient::new(
        &config.url_data,
        &config.url_gateway,
        config.io_timeout_secs,
    )?;
    let specs: HashMap<_, _> = http
        .markets()
        .await?
        .into_iter()
        .map(|listing| (listing.spec.id, listing.spec))
        .collect();
    let span = evidence
        .counts
        .values()
        .map(|counts| counts.books)
        .reduce(|a, b| Books {
            first_ns: a.first_ns.min(b.first_ns),
            last_ns: a.last_ns.max(b.last_ns),
            ..a
        })
        .context("no recorded Kuru markets")?;
    let mut differences = 0_usize;
    for id in &evidence.instruments {
        let spec = specs
            .get(id)
            .with_context(|| format!("unknown Kuru market {id}"))?;
        differences =
            differences.saturating_add(reconcile_market(&http, spec, span, &trades).await?);
    }
    anyhow::ensure!(
        differences == 0,
        "{differences} Kuru reconciliation differences"
    );
    println!(
        "Kuru reconciliation passed for {} markets",
        evidence.instruments.len()
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use nautilus_model::{
        data::BookOrder,
        identifiers::TradeId,
        types::{Price, Quantity},
    };

    fn at(seconds: u64) -> UnixNanos {
        UnixNanos::from(seconds.saturating_mul(1_000_000_000))
    }

    fn batch(snapshot: bool, crossed: bool, seconds: u64) -> anyhow::Result<OrderBookDeltas> {
        let id = instrument_id("WETHUSDC")?;
        let mut rows = Vec::new();
        if snapshot {
            rows.push(OrderBookDelta::clear(id, seconds, at(seconds), at(seconds)));
        }
        for (side, price, flags) in [
            (OrderSide::Buy, if crossed { "102.00" } else { "100.00" }, 0),
            (OrderSide::Sell, "101.00", crate::F_LAST),
        ] {
            rows.push(OrderBookDelta::new(
                id,
                BookAction::Add,
                BookOrder::new(side, Price::from(price), Quantity::from("1.000"), 0),
                flags,
                seconds,
                at(seconds),
                at(seconds),
            ));
        }
        OrderBookDeltas::new_checked(id, rows)
    }

    fn trade(seconds: u64) -> anyhow::Result<TradeTick> {
        Ok(TradeTick::new(
            instrument_id("WETHUSDC")?,
            Price::from("100.00"),
            Quantity::from("0.250"),
            AggressorSide::Buy,
            TradeId::new("12-0"),
            at(seconds),
            at(seconds),
        ))
    }

    #[test]
    fn trade_tuple_comparison_rejects_side_time_price_size_and_duplicate_changes()
    -> anyhow::Result<()> {
        let original = trade(120)?;
        compare_trades([original].iter(), [original].iter())?;
        for field in 0..4 {
            let mut changed = original;
            match field {
                0 => changed.aggressor_side = AggressorSide::Sell,
                1 => changed.ts_event = at(121),
                2 => changed.price = Price::from("101.00"),
                _ => changed.size = Quantity::from("0.500"),
            }
            assert!(compare_trades([changed].iter(), [original].iter()).is_err());
        }
        assert!(compare_trades([original, original].iter(), [original].iter()).is_err());
        assert!(compare_trades([original].iter(), [original, original].iter()).is_err());
        Ok(())
    }

    #[test]
    fn replay_accepts_multiple_definitions_for_the_same_instrument() -> anyhow::Result<()> {
        let root = tempfile::tempdir()?;
        let dir = root.path().to_str().context("path")?;
        let raw: serde_json::Value = serde_json::from_str(
            include_str!("../../../crates/kuru/test_data/markets.jsonl").trim(),
        )?;
        let markets = nt_dex_kuru::parse::markets(
            raw.get("raw")
                .and_then(serde_json::Value::as_str)
                .context("markets")?
                .as_bytes(),
            at(1),
        )?;
        let id = instrument_id("WETHUSDC")?;
        let mut original = markets
            .listings
            .into_iter()
            .find(|row| row.spec.id == id)
            .context("WETH")?
            .instrument;
        let InstrumentAny::CurrencyPair(pair) = &mut original else {
            anyhow::bail!("pair");
        };
        pair.price_precision = 2;
        pair.size_precision = 3;
        pair.price_increment = Price::from("0.01");
        pair.size_increment = Quantity::from("0.001");
        let mut revised = original.clone();
        let InstrumentAny::CurrencyPair(pair) = &mut revised else {
            anyhow::bail!("pair");
        };
        pair.price_increment = Price::from("0.02");
        pair.min_notional = Some(Money::new(25.0, pair.quote_currency));
        pair.ts_event = at(11);
        pair.ts_init = at(11);
        let id = original.id();
        crate::open_catalog(dir).write_instruments(vec![original, revised])?;
        let book = batch(true, false, 10)?;
        let quote = QuoteTick::new(
            id,
            Price::from("100.00"),
            Price::from("101.00"),
            Quantity::from("1.000"),
            Quantity::from("1.000"),
            at(12),
            at(12),
        );
        let mut evidence = Evidence::new(BTreeSet::from([id]));
        let mut counts = Counts::default();
        counts.add_batch(&book);
        counts.add_quote(&quote);
        evidence.counts.insert(id, counts);
        let mut rows: Vec<_> = book.deltas.into_iter().map(Data::BookDelta).collect();
        rows.push(Data::Quote(quote));
        crate::open_catalog(dir).write_data_enum(&rows, None, None, None)?;
        finish_recording(dir, &evidence)?;
        replay(dir)?;
        Ok(())
    }

    #[test]
    fn book_checks_reject_missing_snapshot_last_flag_and_crossing() -> anyhow::Result<()> {
        let mut check = BookCheck::default();
        for row in batch(false, false, 1)?.deltas {
            if row.flags & crate::F_LAST != 0 {
                assert!(check.frame(row).is_err());
            } else {
                check.frame(row)?;
            }
        }
        let mut check = BookCheck::default();
        for mut row in batch(true, false, 1)?.deltas {
            row.flags = 0;
            check.frame(row)?;
        }
        assert!(finish_books(HashMap::from([(instrument_id("WETHUSDC")?, check)])).is_err());
        let mut check = BookCheck::default();
        for row in batch(true, true, 1)?.deltas {
            if let Some(batch) = check.frame(row)? {
                check.rebuild(&batch)?;
            }
        }
        assert!(finish_books(HashMap::from([(instrument_id("WETHUSDC")?, check)])).is_err());
        Ok(())
    }

    #[test]
    fn evidence_checks_catalog_values_missing_markets_and_required_streams() -> anyhow::Result<()> {
        let root = tempfile::tempdir()?;
        let dir = root.path().to_str().context("path")?;
        let id = instrument_id("WETHUSDC")?;
        let book = batch(true, false, 10)?;
        let quote = QuoteTick::new(
            id,
            Price::from("100.00"),
            Price::from("101.00"),
            Quantity::from("1.000"),
            Quantity::from("1.000"),
            at(11),
            at(11),
        );
        let tick = trade(12)?;
        let mut evidence = Evidence::new(BTreeSet::from([id]));
        let mut counts = Counts::default();
        counts.add_batch(&book);
        counts.add_quote(&quote);
        counts.add_trade(&tick);
        evidence.counts.insert(id, counts);
        let mut rows: Vec<_> = book.deltas.into_iter().map(Data::BookDelta).collect();
        rows.extend([Data::Quote(quote), Data::Trade(tick)]);
        crate::open_catalog(dir).write_data_enum(&rows, None, None, None)?;
        finish_recording(dir, &evidence)?;
        assert!(root.path().join(EVIDENCE).exists());
        verify_replay(dir)?;
        let mut changed = evidence.clone();
        changed.counts.get_mut(&id).context("counts")?.trades.digest ^= 1;
        assert!(verify_catalog(dir, &changed, false).is_err());
        changed = evidence.clone();
        changed.instruments.insert(instrument_id("WBTCUSDC")?);
        assert!(verify_catalog(dir, &changed, false).is_err());
        changed = evidence.clone();
        changed.counts.get_mut(&id).context("counts")?.quotes.rows = 0;
        assert!(finish_recording(dir, &changed).is_err());
        Ok(())
    }

    #[test]
    fn observed_candle_settlement_rounding_is_bounded_per_trade() -> anyhow::Result<()> {
        let id = instrument_id("ANTXUSDC")?;
        let tick = TradeTick::new(
            id,
            Price::from("118.15"),
            Quantity::from("0.8447000000"),
            AggressorSide::Sell,
            TradeId::new("59443-0"),
            at(1_797_013_223),
            at(1_797_013_224),
        );
        let recorded = trade_minutes(std::iter::once(&tick))?;
        let candle = nt_dex_kuru::http::Candle {
            open_time: 1_797_013_200,
            open: tick.price,
            high: tick.price,
            low: tick.price,
            close: tick.price,
            quote_volume: "99.8013".parse()?,
            synthetic: false,
        };
        let minute = candle.open_time / 60;
        let span = minute..minute.saturating_add(1);
        assert_eq!(
            recorded.get(&minute).context("minute")?.quote_volume,
            "99.801305".parse::<Decimal>()?
        );
        assert_eq!(
            compare_minutes(
                span.clone(),
                &recorded,
                &recorded,
                std::slice::from_ref(&candle)
            )?,
            0
        );
        let mut off = candle.clone();
        off.quote_volume = "99.801205".parse()?;
        assert_eq!(
            compare_minutes(span.clone(), &recorded, &recorded, &[off])?,
            1
        );
        let mut off = candle;
        off.high = Price::from("118.16");
        assert_eq!(compare_minutes(span, &recorded, &recorded, &[off])?, 1);
        Ok(())
    }

    #[test]
    fn reconciliation_requires_coverage_counts_and_quote_volume() -> anyhow::Result<()> {
        let tick = trade(120)?;
        let recorded = trade_minutes(std::iter::once(&tick))?;
        assert_eq!(
            recorded.get(&2).context("minute")?.quote_volume,
            Decimal::from(25)
        );
        assert!(trade_minutes([&tick, &tick].into_iter()).is_err());
        let candle = nt_dex_kuru::http::Candle {
            open_time: 120,
            open: tick.price,
            high: tick.price,
            low: tick.price,
            close: tick.price,
            quote_volume: Decimal::from(25),
            synthetic: false,
        };
        assert_eq!(
            compare_minutes(2..3, &recorded, &recorded, std::slice::from_ref(&candle))?,
            0
        );
        assert_eq!(compare_minutes(2..3, &recorded, &recorded, &[])?, 1);
        let empty = BTreeMap::new();
        assert_eq!(
            compare_minutes(2..3, &recorded, &empty, std::slice::from_ref(&candle))?,
            1
        );
        let mut synthetic = candle;
        synthetic.quote_volume = Decimal::ZERO;
        synthetic.synthetic = true;
        assert_eq!(
            compare_minutes(2..3, &empty, &empty, &[synthetic.clone()])?,
            0
        );
        assert_eq!(
            compare_minutes(2..3, &recorded, &recorded, &[synthetic])?,
            1
        );
        assert_eq!(
            complete_minutes(Books {
                first_ns: at(60).as_u64(),
                last_ns: at(181).as_u64(),
                ..Books::default()
            })?,
            1..3
        );
        Ok(())
    }
}
