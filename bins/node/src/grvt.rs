//! GRVT public market data recording, evidence checks, incremental book checks and venue
//! reconciliation.
//!
//! - `record-grvt` streams full-depth books, trades, quotes, mark/index and funding into a catalog.
//!   A recorder actor drives the subscriptions, and its bus taps count every delivery per
//!   instrument and stream. The taps subscribe to every data topic on the message bus exactly like
//!   the kernel's catalog writer and stay subscribed until the node is disposed, so they see the
//!   same rows the writer does even while the node shuts down (an actor stops handling data once it
//!   stops running, but the writer does not). Trades, quotes, marks,
//!   index and funding each fold into an order-independent digest (wrapping sum of per-row FNV-1a
//!   over the economic fields with their precisions, `ts_event` and `ts_init`), because rows with
//!   equal `ts_init` may reach the catalog in another order. Book batches fold in order (sequence,
//!   times, actions, prices, sizes, flags). A Clear contributes only its action and flags: the
//!   catalog stores its null order at the instrument precisions.
//! - The evidence names the requested instruments and the required streams (books, quotes, marks,
//!   index, funding; trades may be empty). `verify` decides record and replay alike: every
//!   requested instrument has every required stream, no other instrument appears, and the catalog
//!   recomputes the same counts and digests. Recording writes `grvt-evidence.json` only when that
//!   passes, and `grvt-evidence.failed.json` otherwise.
//! - `scan` reads each catalog stream once in bounded, `ts_init`-ordered chunks and keeps only
//!   per-instrument state: counts, digests, and one `BookCheck` (pending batch, book, last sequence,
//!   batch, snapshot and crossed counts). A full-day catalog never sits in memory.
//! - `BookCheck` rebuilds each book from its first snapshot, accepts a fresh Clear after a
//!   resubscription, and fails on crossed books, updates before a snapshot, or sequences that do
//!   not increase. A resubscription snapshot may repeat the last sequence when nothing changed.
//! - `replay-grvt` requires `grvt-evidence.json` and applies `verify` to the catalog. It then
//!   replays the catalog through a streaming backtest in `REPLAY_WINDOW_NS` windows of `ts_init`
//!   (a book batch shares one `ts_init`, so no window splits one), so memory is bounded by a
//!   window rather than the recording. The recorder actor and its bus taps count what the
//!   backtest delivers, and that must `verify` against the evidence too.
//! - `reconcile-grvt` applies `verify` first, which guarantees books for every recorded instrument
//!   and no data for any other, and keeps the trades it read. The instruments and the window come
//!   from the evidence: the whole minutes inside the book coverage every requested instrument
//!   shares. Up to `RECONCILE_CONCURRENCY` instruments are fetched at once, each fetching
//!   `trade_history` and klines together. It compares every catalog trade with `trade_history` by
//!   ID, price, size, aggressor and event time, rejects duplicate catalog IDs, and compares kline
//!   trade counts for every whole minute. A minute without a kline counts as a difference when
//!   either side has trades in it, and is reported as unverified otherwise.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    num::NonZeroUsize,
    ops::Range,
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
        MStr, TypedHandler, subscribe_book_deltas, subscribe_funding_rates, subscribe_index_prices,
        subscribe_mark_prices, subscribe_quotes, subscribe_trades, unsubscribe_book_deltas,
        unsubscribe_funding_rates, unsubscribe_index_prices, unsubscribe_mark_prices,
        unsubscribe_quotes, unsubscribe_trades,
    },
    nautilus_actor,
};
use nautilus_core::{UnixNanos, datetime::NANOSECONDS_IN_MINUTE};
use nautilus_execution::models::fee::{FeeModelAny, MakerTakerFeeModel};
use nautilus_live::node::LiveNode;
use nautilus_model::{
    data::{
        Data, DataBatch, FundingRateUpdate, IndexPriceUpdate, MarkPriceUpdate, NautilusDataType,
        OrderBookDelta, OrderBookDeltas, QuoteTick, TradeTick,
    },
    enums::{AccountType, AggressorSide, BookAction, BookType, OmsType, OrderSide},
    identifiers::{ActorId, ClientId, InstrumentId, TraderId, Venue},
    instruments::{Instrument, InstrumentAny},
    orderbook::OrderBook,
    types::{Currency, Money},
};
use nautilus_persistence::{
    backend::parquet::catalog::ParquetDataCatalog,
    catalog::{traits::CatalogReader, types::CatalogQuery},
};
use nt_dex_grvt::{
    GRVT, config::GrvtDataClientConfig, factories::GrvtDataClientFactory, http::GrvtHttpClient,
    instrument_id, parse::TickSpec, rest::BarWindow,
};
use serde::{Deserialize, Serialize};
use tokio::task::JoinSet;

const DEFAULT_SYMBOLS: [&str; 3] = ["BTC_USDT_Perp", "ETH_USDT_Perp", "SOL_USDT_Perp"];
const EVIDENCE: &str = "grvt-evidence.json";
const FAILED_EVIDENCE: &str = "grvt-evidence.failed.json";
const FNV_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
const FNV_PRIME: u64 = 0x0100_0000_01b3;
const SCAN_CHUNK_ROWS: usize = 10_000;
const REPLAY_WINDOW_NS: u64 = 15 * NANOSECONDS_IN_MINUTE;
const RECONCILE_CONCURRENCY: usize = 3;
const REQUIRED: [Stream; 5] = [
    Stream::Books,
    Stream::Quotes,
    Stream::Marks,
    Stream::Index,
    Stream::Funding,
];

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Stream {
    Books,
    Trades,
    Quotes,
    Marks,
    Index,
    Funding,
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
    marks: Rows,
    index: Rows,
    funding: Rows,
    books: Books,
}

impl Counts {
    fn rows(&self, stream: Stream) -> u64 {
        match stream {
            Stream::Books => self.books.batches,
            Stream::Trades => self.trades.rows,
            Stream::Quotes => self.quotes.rows,
            Stream::Marks => self.marks.rows,
            Stream::Index => self.index.rows,
            Stream::Funding => self.funding.rows,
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

    fn add_mark(&mut self, row: &MarkPriceUpdate) {
        let hash = fixed(
            FNV_OFFSET,
            row.value.raw().to_le_bytes(),
            row.value.precision,
        );
        self.marks.add(times(hash, row.ts_event, row.ts_init));
    }

    fn add_index(&mut self, row: &IndexPriceUpdate) {
        let hash = fixed(
            FNV_OFFSET,
            row.value.raw().to_le_bytes(),
            row.value.precision,
        );
        self.index.add(times(hash, row.ts_event, row.ts_init));
    }

    fn add_funding(&mut self, row: &FundingRateUpdate) {
        let rate = row.rate.to_string();
        let mut hash = fold(FNV_OFFSET, rate.as_bytes());
        hash = fold(hash, &[0xff]);
        hash = match row.interval {
            Some(minutes) => fold(fold(hash, &[1]), &minutes.to_le_bytes()),
            None => fold(hash, &[0]),
        };
        hash = match row.next_funding_ns {
            Some(ts) => fold(fold(hash, &[1]), &ts.as_u64().to_le_bytes()),
            None => fold(hash, &[0]),
        };
        self.funding.add(times(hash, row.ts_event, row.ts_init));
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
                "missing {}; record with record-grvt (a recording that failed its checks \
                 leaves {FAILED_EVIDENCE} instead)",
                path.display()
            )
        })?;
        serde_json::from_slice(&bytes)
            .with_context(|| format!("{} is not GRVT recording evidence", path.display()))
    }

    fn coverage(&self) -> anyhow::Result<(UnixNanos, UnixNanos)> {
        let mut window: Option<(u64, u64)> = None;
        for id in &self.instruments {
            let books = self
                .counts
                .get(id)
                .map(|counts| counts.books)
                .filter(|books| books.batches > 0)
                .with_context(|| format!("GRVT evidence has no books for {id}"))?;
            window = Some(
                window.map_or((books.first_ns, books.last_ns), |(start, end)| {
                    (start.max(books.first_ns), end.min(books.last_ns))
                }),
            );
        }
        let (start, end) = window.context("GRVT evidence names no instruments")?;
        anyhow::ensure!(start <= end, "GRVT instruments share no book coverage");
        Ok((UnixNanos::from(start), UnixNanos::from(end)))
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
        Err(_) => log::error!("GRVT evidence lock poisoned"),
    })
}

struct Taps {
    trades: TypedHandler<TradeTick>,
    quotes: TypedHandler<QuoteTick>,
    deltas: TypedHandler<OrderBookDeltas>,
    marks: TypedHandler<MarkPriceUpdate>,
    index: TypedHandler<IndexPriceUpdate>,
    funding: TypedHandler<FundingRateUpdate>,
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
            marks: tap(
                live,
                |v: &MarkPriceUpdate| v.instrument_id,
                Counts::add_mark,
            ),
            index: tap(
                live,
                |v: &IndexPriceUpdate| v.instrument_id,
                Counts::add_index,
            ),
            funding: tap(
                live,
                |v: &FundingRateUpdate| v.instrument_id,
                Counts::add_funding,
            ),
        };
        let all = MStr::pattern("*");
        subscribe_trades(all, taps.trades.clone(), None);
        subscribe_quotes(all, taps.quotes.clone(), None);
        subscribe_book_deltas(all, taps.deltas.clone(), None);
        subscribe_mark_prices(all, taps.marks.clone(), None);
        subscribe_index_prices(all, taps.index.clone(), None);
        subscribe_funding_rates(all, taps.funding.clone(), None);
        taps
    }

    fn unsubscribe(&self) {
        let all = MStr::pattern("*");
        unsubscribe_trades(all, &self.trades);
        unsubscribe_quotes(all, &self.quotes);
        unsubscribe_book_deltas(all, &self.deltas);
        unsubscribe_mark_prices(all, &self.marks);
        unsubscribe_index_prices(all, &self.index);
        unsubscribe_funding_rates(all, &self.funding);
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
                actor_id: Some(ActorId::from("GRVT-RECORDER")),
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
        let client = Some(ClientId::new(GRVT));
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
        self.subscribe_mark_prices(ids.clone(), client, None);
        self.subscribe_index_prices(ids.clone(), client, None);
        self.subscribe_funding_rates(ids, client, None);
        Ok(())
    }

    fn on_stop(&mut self) -> anyhow::Result<()> {
        let client = Some(ClientId::new(GRVT));
        let ids = self.ids.clone();
        self.unsubscribe_trades(ids.clone(), client, None);
        self.unsubscribe_quotes(ids.clone(), client, None);
        self.unsubscribe_book_deltas(ids.clone(), client, None);
        self.unsubscribe_mark_prices(ids.clone(), client, None);
        self.unsubscribe_index_prices(ids.clone(), client, None);
        self.unsubscribe_funding_rates(ids, client, None);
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
            "Clear inside a GRVT batch for {id}"
        );
        anyhow::ensure!(
            self.pending
                .first()
                .is_none_or(|first| first.sequence == row.sequence),
            "mixed sequences inside a GRVT batch for {id}"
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
            "GRVT update before the first snapshot for {id}"
        );
        anyhow::ensure!(
            self.last
                .is_none_or(|previous| previous < deltas.sequence
                    || (snapshot && previous == deltas.sequence)),
            "GRVT book sequence did not increase for {id} at {}",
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
        "incomplete GRVT batch in catalog"
    );
    let checks: BTreeMap<_, _> = checks
        .into_iter()
        .filter(|(_, check)| check.book.is_some())
        .collect();
    for (id, check) in &checks {
        log::info!(
            "GRVT {id}: {} book batches, {} snapshots, {} crossed",
            check.batches,
            check.snapshots,
            check.crossed
        );
    }
    let crossed: usize = checks.values().map(|check| check.crossed).sum();
    anyhow::ensure!(crossed == 0, "{crossed} crossed GRVT book states");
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
        NautilusDataType::MarkPriceUpdate,
        NautilusDataType::IndexPriceUpdate,
        NautilusDataType::FundingRateUpdate,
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
                DataBatch::MarkPrice(rows) => {
                    for row in rows.iter() {
                        counts.entry(row.instrument_id).or_default().add_mark(row);
                        widen(span, row.ts_init);
                    }
                }
                DataBatch::IndexPrice(rows) => {
                    for row in rows.iter() {
                        counts.entry(row.instrument_id).or_default().add_index(row);
                        widen(span, row.ts_init);
                    }
                }
                DataBatch::FundingRate(rows) => {
                    for row in rows.iter() {
                        counts
                            .entry(row.instrument_id)
                            .or_default()
                            .add_funding(row);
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
                _ => anyhow::bail!("GRVT catalog query for {data_type} returned another type"),
            }
        }
    }
    finish_books(books)?;
    Ok(result)
}

fn verify(evidence: &Evidence, catalog: &BTreeMap<InstrumentId, Counts>) -> anyhow::Result<()> {
    anyhow::ensure!(
        evidence.required == REQUIRED,
        "GRVT evidence requires {:?}, expected {REQUIRED:?}",
        evidence.required
    );
    anyhow::ensure!(
        !evidence.instruments.is_empty(),
        "GRVT evidence names no instruments"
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
            log::warn!("GRVT recorded no trades for {id}");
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
        "GRVT catalog does not match a complete recording:\n{}",
        problems.join("\n")
    );
    Ok(())
}

fn verify_catalog(
    dir: &str,
    evidence: &Evidence,
    keep_trades: bool,
) -> anyhow::Result<Vec<TradeTick>> {
    let catalog = scan(dir, SCAN_CHUNK_ROWS, keep_trades)?;
    verify(evidence, &catalog.counts)?;
    Ok(catalog.trades)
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
        "GRVT catalog matches the live evidence: {:?}",
        evidence.counts
    );
    Ok(())
}

pub(crate) async fn record(dir: &str, args: &[&str]) -> anyhow::Result<()> {
    let mut args = args.iter().copied();
    let mut ids = BTreeSet::new();
    let mut config = GrvtDataClientConfig::default();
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
            symbol => {
                ids.insert(instrument_id(symbol)?);
            }
        }
    }
    if ids.is_empty() {
        for symbol in DEFAULT_SYMBOLS {
            ids.insert(instrument_id(symbol)?);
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
    let mut node = LiveNode::builder(TraderId::from("GRVT-RECORDER-001"), Environment::Live)?
        .with_logging(logging)
        .with_delay_post_stop_secs(2)
        .with_streaming_config(streaming)
        .add_data_client(
            Some(GRVT.to_owned()),
            Box::new(GrvtDataClientFactory),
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
        "unpromoted GRVT files"
    );
    let mut evidence = Evidence::new(ids);
    evidence.counts = live
        .lock()
        .map_err(|_| anyhow::anyhow!("GRVT evidence lock poisoned"))?
        .clone();
    finish_recording(dir, &evidence)
}

type Span = (UnixNanos, UnixNanos);

fn verify_replay(dir: &str) -> anyhow::Result<(Evidence, Span)> {
    let evidence = Evidence::read(dir)?;
    let scanned = scan(dir, SCAN_CHUNK_ROWS, false)?;
    verify(&evidence, &scanned.counts)?;
    Ok((evidence, scanned.span.context("empty GRVT catalog")?))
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
        NautilusDataType::MarkPriceUpdate,
        NautilusDataType::IndexPriceUpdate,
        NautilusDataType::FundingRateUpdate,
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
                DataBatch::MarkPrice(rows) => {
                    data.extend(rows.iter().copied().map(Data::MarkPrice));
                }
                DataBatch::IndexPrice(rows) => {
                    data.extend(rows.iter().copied().map(Data::IndexPrice));
                }
                DataBatch::FundingRate(rows) => {
                    data.extend(rows.iter().copied().map(Data::FundingRate));
                }
                DataBatch::BookDelta(rows) => {
                    for &row in rows.iter() {
                        let check = books.entry(row.instrument_id).or_default();
                        if let Some(batch) = check.frame(row)? {
                            data.push(Data::BookDeltas(Box::new(batch)));
                        }
                    }
                }
                _ => anyhow::bail!("GRVT catalog query for {data_type} returned another type"),
            }
        }
    }
    Ok(data)
}

fn replay_engine(instruments: &[InstrumentAny]) -> anyhow::Result<BacktestEngine> {
    let mut engine = BacktestEngine::new(BacktestEngineConfig::builder().build())?;
    engine.add_venue(
        SimulatedVenueConfig::builder()
            .venue(Venue::new(GRVT))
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
        instruments.len() == evidence.instruments.len(),
        "missing GRVT instrument definitions"
    );
    let mut engine = replay_engine(&instruments)?;
    let delivered = Live::default();
    engine.add_actor(Recorder::new(
        evidence.instruments.iter().copied().collect(),
        Arc::clone(&delivered),
    ))?;
    let mut books = HashMap::new();
    let mut from = first.as_u64();
    while from <= last.as_u64() {
        let to = from.saturating_add(REPLAY_WINDOW_NS - 1).min(last.as_u64());
        let data = window(&mut catalog, (from.into(), to.into()), &mut books)?;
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
        .map_err(|_| anyhow::anyhow!("GRVT evidence lock poisoned"))?
        .clone();
    verify(&evidence, &delivered).context("GRVT backtest delivered other data than the catalog")?;
    let total = |pick: fn(&Counts) -> u64| delivered.values().map(pick).sum::<u64>();
    log::info!(
        "Replayed {} trades, {} quotes, {} book batches, {} marks, {} index prices and {} \
         funding updates through a streaming backtest",
        total(|c| c.trades.rows),
        total(|c| c.quotes.rows),
        total(|c| c.books.batches),
        total(|c| c.marks.rows),
        total(|c| c.index.rows),
        total(|c| c.funding.rows),
    );
    Ok(())
}

fn minute(ts: UnixNanos) -> u64 {
    ts.as_u64() / NANOSECONDS_IN_MINUTE
}

fn whole_minutes(evidence: &Evidence) -> anyhow::Result<Range<u64>> {
    let (start, end) = evidence.coverage()?;
    let minutes = minute(start).saturating_add(1)..minute(end);
    anyhow::ensure!(
        minutes.end > minutes.start,
        "recording is shorter than one whole minute"
    );
    Ok(minutes)
}

type VenueHistory = (Vec<TradeTick>, HashMap<u64, u64>);

async fn fetch(
    http: GrvtHttpClient,
    spec: TickSpec,
    (from, to): (UnixNanos, UnixNanos),
) -> anyhow::Result<(InstrumentId, VenueHistory)> {
    let bar_type = format!("{}-1-MINUTE-LAST-EXTERNAL", spec.id).parse()?;
    let (trades, candles) = tokio::try_join!(
        http.trades(spec, Some(from), Some(to), None),
        http.candles(
            spec,
            bar_type,
            (Some(from), Some(to)),
            None,
            BarWindow::Open
        ),
    )?;
    let candles = candles
        .into_iter()
        .map(|candle| (minute(candle.open_time), candle.trades))
        .collect();
    Ok((spec.id, (trades, candles)))
}

pub(crate) async fn reconcile(dir: &str) -> anyhow::Result<()> {
    let evidence = Evidence::read(dir)?;
    let trades = verify_catalog(dir, &evidence, true)?;
    let minutes = whole_minutes(&evidence)?;
    let config = GrvtDataClientConfig::default();
    let http = GrvtHttpClient::new(&config.url_http, config.io_timeout_secs)?;
    let specs: HashMap<_, _> = http
        .instruments()
        .await?
        .into_iter()
        .map(|listing| (listing.spec.id, listing.spec))
        .collect();
    let mut queue = evidence
        .instruments
        .iter()
        .map(|id| {
            specs
                .get(id)
                .copied()
                .with_context(|| format!("unknown GRVT {id}"))
        })
        .collect::<anyhow::Result<Vec<_>>>()?
        .into_iter();
    let window = bounds(&minutes);
    println!(
        "reconciling {} whole minutes from {} to {}",
        minutes.end.saturating_sub(minutes.start),
        window.0.to_rfc3339(),
        window.1.to_rfc3339()
    );
    let mut tasks = JoinSet::new();
    let mut venue = BTreeMap::new();
    loop {
        while tasks.len() < RECONCILE_CONCURRENCY
            && let Some(spec) = queue.next()
        {
            tasks.spawn(fetch(http.clone(), spec, window));
        }
        let Some(fetched) = tasks.join_next().await else {
            break;
        };
        let (id, rows) = fetched??;
        venue.insert(id, rows);
    }
    let mut differences = 0_usize;
    for (id, (rows, candles)) in venue {
        let report = Reconciliation::new(id, &trades, rows, &candles, minutes.clone());
        println!("  {id}: {report}");
        differences = differences.saturating_add(report.differences());
    }
    anyhow::ensure!(
        differences == 0,
        "{differences} GRVT reconciliation differences"
    );
    Ok(())
}

fn bounds(minutes: &Range<u64>) -> (UnixNanos, UnixNanos) {
    (
        UnixNanos::from(minutes.start.saturating_mul(NANOSECONDS_IN_MINUTE)),
        UnixNanos::from(
            minutes
                .end
                .saturating_mul(NANOSECONDS_IN_MINUTE)
                .saturating_sub(1),
        ),
    )
}

#[derive(Debug, Default, PartialEq, Eq)]
struct Reconciliation {
    recorded: usize,
    venue: usize,
    duplicates: usize,
    missing: usize,
    extra: usize,
    changed: usize,
    klines: usize,
    minutes: usize,
    minute_differences: usize,
    unverified: usize,
}

impl Reconciliation {
    fn new(
        id: InstrumentId,
        trades: &[TradeTick],
        venue: Vec<TradeTick>,
        candles: &HashMap<u64, u64>,
        minutes: Range<u64>,
    ) -> Self {
        let (from, to) = bounds(&minutes);
        let recorded: Vec<&TradeTick> = trades
            .iter()
            .filter(|trade| trade.instrument_id == id && (from..=to).contains(&trade.ts_event))
            .collect();
        let mut by_id = BTreeMap::new();
        let mut duplicates = 0_usize;
        for &trade in &recorded {
            if by_id.insert(trade.trade_id.to_string(), trade).is_some() {
                duplicates = duplicates.saturating_add(1);
            }
        }
        let venue_len = venue.len();
        let venue: BTreeMap<String, TradeTick> = venue
            .into_iter()
            .filter(|trade| trade.instrument_id == id && (from..=to).contains(&trade.ts_event))
            .map(|trade| (trade.trade_id.to_string(), trade))
            .collect();
        let missing = venue.keys().filter(|key| !by_id.contains_key(*key)).count();
        let extra = by_id.keys().filter(|key| !venue.contains_key(*key)).count();
        let changed = by_id
            .iter()
            .filter(|(key, ours)| {
                venue
                    .get(*key)
                    .is_some_and(|theirs| !same_trade(ours, theirs))
            })
            .inspect(|(key, ours)| {
                println!("    {key}: catalog {ours:?} venue {:?}", venue.get(*key));
            })
            .count();
        let ours = by_minute(recorded.iter().map(|trade| trade.ts_event));
        let theirs = by_minute(venue.values().map(|trade| trade.ts_event));
        let (minute_differences, unverified) =
            check_minutes(minutes.clone(), &ours, &theirs, candles);
        Self {
            recorded: recorded.len(),
            venue: venue_len,
            duplicates,
            missing,
            extra,
            changed,
            klines: candles.len(),
            minutes: usize::try_from(minutes.end.saturating_sub(minutes.start))
                .unwrap_or(usize::MAX),
            minute_differences,
            unverified,
        }
    }

    fn differences(&self) -> usize {
        self.duplicates
            .saturating_add(self.missing)
            .saturating_add(self.extra)
            .saturating_add(self.changed)
            .saturating_add(self.minute_differences)
    }
}

impl std::fmt::Display for Reconciliation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "recorded {} trades, trade_history {}, {} duplicate IDs, missing {}, extra {}, \
             changed {}; klines {} of {} minutes, {} differ, {} without a kline and without trades",
            self.recorded,
            self.venue,
            self.duplicates,
            self.missing,
            self.extra,
            self.changed,
            self.klines,
            self.minutes,
            self.minute_differences,
            self.unverified
        )
    }
}

fn by_minute(times: impl Iterator<Item = UnixNanos>) -> BTreeMap<u64, u64> {
    let mut counts = BTreeMap::<u64, u64>::new();
    for time in times {
        let count = counts.entry(minute(time)).or_default();
        *count = count.saturating_add(1);
    }
    counts
}

fn check_minutes(
    minutes: Range<u64>,
    ours: &BTreeMap<u64, u64>,
    theirs: &BTreeMap<u64, u64>,
    candles: &HashMap<u64, u64>,
) -> (usize, usize) {
    let (mut differences, mut unverified) = (0_usize, 0_usize);
    for m in minutes {
        let recorded = ours.get(&m).copied().unwrap_or_default();
        match candles.get(&m) {
            Some(&kline) if kline == recorded => {}
            Some(_) => differences = differences.saturating_add(1),
            None if recorded > 0 || theirs.contains_key(&m) => {
                differences = differences.saturating_add(1);
            }
            None => unverified = unverified.saturating_add(1),
        }
    }
    (differences, unverified)
}

fn same_trade(ours: &TradeTick, theirs: &TradeTick) -> bool {
    ours.price == theirs.price
        && ours.price.precision == theirs.price.precision
        && ours.size == theirs.size
        && ours.size.precision == theirs.size.precision
        && ours.aggressor_side == theirs.aggressor_side
        && ours.ts_event == theirs.ts_event
}

#[cfg(test)]
mod tests {
    use nautilus_model::{
        data::{BookOrder, Data, HasTsInit},
        identifiers::TradeId,
        types::{Price, Quantity},
    };

    use super::*;

    const T0: u64 = 1_800_000_000_000_000_000;
    const SECOND: u64 = 1_000_000_000;

    fn at(seconds: u64) -> UnixNanos {
        UnixNanos::from(seconds.saturating_mul(SECOND).saturating_add(T0))
    }

    fn delta(
        id: InstrumentId,
        action: BookAction,
        side: OrderSide,
        price: &str,
        flags: u8,
        sequence: u64,
        seconds: u64,
    ) -> anyhow::Result<OrderBookDelta> {
        let order = BookOrder::new(
            side,
            price.parse().map_err(anyhow::Error::msg)?,
            Quantity::from("1.000"),
            0,
        );
        Ok(OrderBookDelta::new(
            id,
            action,
            order,
            flags,
            sequence,
            at(seconds),
            at(seconds),
        ))
    }

    #[derive(Clone, Debug)]
    struct Fixture {
        batches: Vec<OrderBookDeltas>,
        rows: Vec<Data>,
    }

    impl Fixture {
        fn new(symbol: &str) -> anyhow::Result<Self> {
            let id = instrument_id(symbol)?;
            let snapshot = nt_dex_aster::common::F_SNAPSHOT;
            let last = crate::F_LAST;
            let batches = vec![
                OrderBookDeltas::new_checked(
                    id,
                    vec![
                        OrderBookDelta::clear(id, 10, at(10), at(10)),
                        delta(
                            id,
                            BookAction::Add,
                            OrderSide::Buy,
                            "100.0",
                            snapshot,
                            10,
                            10,
                        )?,
                        delta(
                            id,
                            BookAction::Add,
                            OrderSide::Sell,
                            "101.0",
                            snapshot | last,
                            10,
                            10,
                        )?,
                    ],
                )?,
                OrderBookDeltas::new_checked(
                    id,
                    vec![delta(
                        id,
                        BookAction::Update,
                        OrderSide::Buy,
                        "100.5",
                        last,
                        11,
                        150,
                    )?],
                )?,
            ];
            let quote = |bid: &str, seconds| {
                QuoteTick::new(
                    id,
                    Price::from(bid),
                    Price::from("101.0"),
                    Quantity::from("1.000"),
                    Quantity::from("2.000"),
                    at(seconds),
                    at(seconds),
                )
            };
            let trade = |trade_id: &str, seconds| {
                TradeTick::new(
                    id,
                    Price::from("100.5"),
                    Quantity::from("0.250"),
                    AggressorSide::Buy,
                    TradeId::new(trade_id),
                    at(seconds),
                    at(seconds),
                )
            };
            let mark = |value: &str, seconds| {
                MarkPriceUpdate::new(id, Price::from(value), at(seconds), at(seconds))
            };
            let rows = vec![
                Data::Quote(quote("100.0", 11)),
                Data::MarkPrice(mark("100.1", 20)),
                Data::IndexPrice(IndexPriceUpdate::new(
                    id,
                    Price::from("100.2"),
                    at(20),
                    at(20),
                )),
                Data::FundingRate(FundingRateUpdate {
                    instrument_id: id,
                    rate: "0.000125".parse()?,
                    interval: Some(480),
                    next_funding_ns: Some(at(3_600)),
                    ts_event: at(20),
                    ts_init: at(20),
                }),
                Data::MarkPrice(mark("100.2", 40)),
                Data::MarkPrice(mark("100.3", 40)),
                Data::Trade(trade("1-1", 70)),
                Data::Trade(trade("1-2", 90)),
                Data::Quote(quote("100.5", 151)),
            ];
            Ok(Self { batches, rows })
        }

        fn without(mut self, keep: impl Fn(&Data) -> bool) -> Self {
            self.rows.retain(keep);
            self
        }

        fn map(mut self, index: usize, change: impl FnOnce(&mut Data)) -> Self {
            if let Some(row) = self.rows.get_mut(index) {
                change(row);
            }
            self
        }

        fn live(fixtures: &[Self]) -> anyhow::Result<BTreeMap<InstrumentId, Counts>> {
            let mut counts = BTreeMap::<InstrumentId, Counts>::new();
            for fixture in fixtures {
                for batch in &fixture.batches {
                    counts
                        .entry(batch.instrument_id)
                        .or_default()
                        .add_batch(batch);
                }
                for row in fixture.rows.iter().rev() {
                    let entry = counts.entry(row.instrument_id()).or_default();
                    match row {
                        Data::Trade(value) => entry.add_trade(value),
                        Data::Quote(value) => entry.add_quote(value),
                        Data::MarkPrice(value) => entry.add_mark(value),
                        Data::IndexPrice(value) => entry.add_index(value),
                        Data::FundingRate(value) => entry.add_funding(value),
                        other => anyhow::bail!("unexpected fixture row {other:?}"),
                    }
                }
            }
            Ok(counts)
        }

        fn write(fixtures: &[Self], dir: &str) -> anyhow::Result<()> {
            let mut data: Vec<Data> = fixtures
                .iter()
                .flat_map(|fixture| {
                    fixture
                        .batches
                        .iter()
                        .flat_map(|batch| batch.deltas.iter().copied().map(Data::BookDelta))
                        .chain(fixture.rows.iter().cloned())
                })
                .collect();
            data.sort_by_key(Data::ts_init);
            std::fs::create_dir_all(dir)?;
            crate::open_catalog(dir).write_data_enum(&data, None, None, None)
        }
    }

    fn ids(symbols: &[&str]) -> anyhow::Result<BTreeSet<InstrumentId>> {
        symbols.iter().map(|symbol| instrument_id(symbol)).collect()
    }

    struct Recording {
        _root: tempfile::TempDir,
        dir: String,
        result: anyhow::Result<()>,
    }

    fn record(
        requested: &[&str],
        live: &[Fixture],
        stored: &[Fixture],
    ) -> anyhow::Result<Recording> {
        let root = tempfile::tempdir()?;
        let dir = root
            .path()
            .join("catalog")
            .to_str()
            .context("catalog path is not UTF-8")?
            .to_owned();
        Fixture::write(stored, &dir)?;
        let mut evidence = Evidence::new(ids(requested)?);
        evidence.counts = Fixture::live(live)?;
        let result = finish_recording(&dir, &evidence);
        Ok(Recording {
            _root: root,
            dir,
            result,
        })
    }

    fn both() -> anyhow::Result<[Fixture; 2]> {
        Ok([
            Fixture::new("BTC_USDT_Perp")?,
            Fixture::new("ETH_USDT_Perp")?,
        ])
    }

    #[test]
    fn complete_recording_writes_evidence_that_replay_accepts() -> anyhow::Result<()> {
        let fixtures = both()?;
        let recording = record(&["BTC_USDT_Perp", "ETH_USDT_Perp"], &fixtures, &fixtures)?;
        recording.result?;
        let dir = Path::new(&recording.dir);
        assert!(dir.join(EVIDENCE).exists());
        assert!(!dir.join(FAILED_EVIDENCE).exists());
        verify_replay(&recording.dir)?;
        let counts = scan(&recording.dir, SCAN_CHUNK_ROWS, false)?.counts;
        assert_eq!(counts, Fixture::live(&fixtures)?);
        assert_eq!(
            counts,
            scan(&recording.dir, 1, true)?.counts,
            "one-row chunks split every batch"
        );
        Ok(())
    }

    type Case = (&'static str, Vec<Fixture>, Vec<Fixture>);

    fn eth_changed(
        name: &'static str,
        change: impl FnOnce(Fixture) -> Fixture,
    ) -> anyhow::Result<Case> {
        let [btc, eth] = both()?;
        Ok((name, both()?.to_vec(), vec![btc, change(eth)]))
    }

    fn eth_row(name: &'static str, index: usize, change: fn(&mut Data)) -> anyhow::Result<Case> {
        eth_changed(name, |eth| eth.map(index, change))
    }

    fn bad_recordings() -> anyhow::Result<Vec<Case>> {
        let [btc, eth] = both()?;
        let no_funding = eth
            .clone()
            .without(|row| !matches!(row, Data::FundingRate(_)));
        let with_sol = vec![btc.clone(), eth, Fixture::new("SOL_USDT_Perp")?];
        Ok(vec![
            (
                "ETH funding absent",
                vec![btc.clone(), no_funding.clone()],
                vec![btc.clone(), no_funding],
            ),
            ("ETH absent", vec![btc.clone()], vec![btc]),
            eth_row("ETH mark repeats the previous value", 5, |row| {
                if let Data::MarkPrice(mark) = row {
                    mark.value = Price::from("100.2");
                }
            })?,
            eth_row("ETH quote ts_init moved", 0, |row| {
                if let Data::Quote(quote) = row {
                    quote.ts_init = UnixNanos::from(quote.ts_init.as_u64().saturating_add(1));
                }
            })?,
            eth_row("ETH trade ts_event moved", 6, |row| {
                if let Data::Trade(trade) = row {
                    trade.ts_event = UnixNanos::from(trade.ts_event.as_u64().saturating_sub(1));
                }
            })?,
            eth_row("ETH index precision changed", 2, |row| {
                if let Data::IndexPrice(index) = row {
                    index.value = Price::from("100.20");
                }
            })?,
            eth_row("ETH next funding time lost", 3, |row| {
                if let Data::FundingRate(funding) = row {
                    funding.next_funding_ns = None;
                }
            })?,
            eth_changed("ETH book batch lost", |mut eth| {
                eth.batches.pop();
                eth
            })?,
            eth_changed("ETH catalog has no books", |mut eth| {
                eth.batches.clear();
                eth
            })?,
            ("SOL was not requested", with_sol.clone(), with_sol.clone()),
            ("SOL catalog holds only a trade", both()?.to_vec(), {
                let mut sol_trade =
                    Fixture::new("SOL_USDT_Perp")?.without(|row| matches!(row, Data::Trade(_)));
                sol_trade.batches.clear();
                let [btc, eth] = both()?;
                vec![btc, eth, sol_trade]
            }),
            (
                "SOL catalog rows were not delivered",
                both()?.to_vec(),
                with_sol,
            ),
        ])
    }

    #[test]
    fn incomplete_or_changed_recordings_fail_record_and_replay() -> anyhow::Result<()> {
        for (name, live, stored) in bad_recordings()? {
            let recording = record(&["BTC_USDT_Perp", "ETH_USDT_Perp"], &live, &stored)?;
            let dir = Path::new(&recording.dir);
            assert!(recording.result.is_err(), "{name}: record accepted it");
            assert!(!dir.join(EVIDENCE).exists(), "{name}: wrote {EVIDENCE}");
            assert!(
                dir.join(FAILED_EVIDENCE).exists(),
                "{name}: no {FAILED_EVIDENCE}"
            );
            assert!(
                verify_replay(&recording.dir).is_err(),
                "{name}: replay without evidence"
            );
            std::fs::copy(dir.join(FAILED_EVIDENCE), dir.join(EVIDENCE))?;
            assert!(
                verify_replay(&recording.dir).is_err(),
                "{name}: replay accepted it"
            );
        }
        Ok(())
    }

    #[test]
    fn replay_rejects_evidence_without_the_required_streams() -> anyhow::Result<()> {
        let fixtures = both()?;
        let recording = record(&["BTC_USDT_Perp", "ETH_USDT_Perp"], &fixtures, &fixtures)?;
        recording.result?;
        let path = Path::new(&recording.dir).join(EVIDENCE);
        let mut evidence = Evidence::read(&recording.dir)?;
        evidence
            .required
            .retain(|stream| *stream != Stream::Funding);
        std::fs::write(&path, serde_json::to_vec(&evidence)?)?;
        assert!(verify_replay(&recording.dir).is_err());
        Ok(())
    }

    #[test]
    fn reconcile_window_is_the_whole_minutes_every_instrument_shares() -> anyhow::Result<()> {
        let fixtures = both()?;
        let mut evidence = Evidence::new(ids(&["BTC_USDT_Perp", "ETH_USDT_Perp"])?);
        evidence.counts = Fixture::live(&fixtures)?;
        let first = (T0 + 10 * SECOND) / NANOSECONDS_IN_MINUTE + 1;
        assert_eq!(
            whole_minutes(&evidence)?,
            first..(T0 + 150 * SECOND) / NANOSECONDS_IN_MINUTE
        );
        let eth = instrument_id("ETH_USDT_Perp")?;
        let mut no_eth_books = evidence.clone();
        if let Some(counts) = no_eth_books.counts.get_mut(&eth) {
            counts.books = Books::default();
        }
        assert!(whole_minutes(&no_eth_books).is_err(), "ETH has no books");
        let mut no_eth = evidence.clone();
        no_eth.counts.remove(&eth);
        assert!(whole_minutes(&no_eth).is_err(), "ETH has no counts");
        let mut short = evidence.clone();
        for counts in short.counts.values_mut() {
            counts.books.first_ns = first * NANOSECONDS_IN_MINUTE;
            counts.books.last_ns = (first + 1) * NANOSECONDS_IN_MINUTE - 1;
        }
        assert!(whole_minutes(&short).is_err(), "no whole minute");
        Ok(())
    }

    #[test]
    fn reconcile_keeps_the_trades_it_verified() -> anyhow::Result<()> {
        let fixtures = both()?;
        let recording = record(&["BTC_USDT_Perp", "ETH_USDT_Perp"], &fixtures, &fixtures)?;
        recording.result?;
        let evidence = Evidence::read(&recording.dir)?;
        let mut kept = verify_catalog(&recording.dir, &evidence, true)?;
        let mut stored = crate::open_catalog(&recording.dir).trade_ticks(None, None, None)?;
        let key = |trade: &TradeTick| (trade.instrument_id, trade.ts_init, trade.trade_id);
        kept.sort_by_key(key);
        stored.sort_by_key(key);
        assert_eq!(kept.len(), 4);
        assert_eq!(kept, stored);
        assert_eq!(verify_catalog(&recording.dir, &evidence, false)?, []);
        Ok(())
    }

    #[test]
    fn reconciliation_counts_every_difference() -> anyhow::Result<()> {
        let id = instrument_id("BTC_USDT_Perp")?;
        let start = T0 / NANOSECONDS_IN_MINUTE + 1;
        let minutes = start..start + 2;
        let trade = |trade_id: &str, offset: u64| {
            let ts = UnixNanos::from(start * NANOSECONDS_IN_MINUTE + offset);
            TradeTick::new(
                id,
                Price::from("100.0"),
                Quantity::from("0.000552948"),
                AggressorSide::Buy,
                TradeId::new(trade_id),
                ts,
                ts,
            )
        };
        let venue = vec![
            trade("1-1", 1),
            trade("1-2", 2),
            trade("2-1", NANOSECONDS_IN_MINUTE + 1),
        ];
        let candles = HashMap::from([(start, 2), (start + 1, 1)]);
        let run = |ours: &[TradeTick]| {
            Reconciliation::new(id, ours, venue.clone(), &candles, minutes.clone()).differences()
        };
        assert_eq!(run(&venue), 0);
        let changed = [
            TradeTick {
                price: Price::from("100.1"),
                ..trade("1-1", 1)
            },
            trade("1-2", 2),
            trade("2-1", NANOSECONDS_IN_MINUTE + 1),
        ];
        assert_eq!(run(&changed), 1, "changed price");
        let mut duplicate = venue.clone();
        duplicate.push(trade("1-2", 2));
        assert_eq!(run(&duplicate), 2, "duplicate ID and its minute count");
        assert_eq!(run(&venue[..2]), 2, "missing trade and its minute count");
        let mut extra = venue.clone();
        extra.push(trade("1-3", 3));
        assert_eq!(run(&extra), 2, "extra trade and its minute count");
        let other = instrument_id("ETH_USDT_Perp")?;
        let mut foreign = venue.clone();
        foreign.push(TradeTick {
            instrument_id: other,
            ..trade("9-9", 3)
        });
        assert_eq!(
            run(&foreign),
            0,
            "another instrument is reconciled separately"
        );
        Ok(())
    }

    #[test]
    fn book_digest_catches_a_lost_batch_a_changed_level_and_a_moved_time() -> anyhow::Result<()> {
        let id = instrument_id("BTC_USDT_Perp")?;
        let batch = |sequence: u64, price: &str, seconds: u64| -> anyhow::Result<OrderBookDeltas> {
            OrderBookDeltas::new_checked(
                id,
                vec![delta(
                    id,
                    BookAction::Update,
                    OrderSide::Buy,
                    price,
                    crate::F_LAST,
                    sequence,
                    seconds,
                )?],
            )
        };
        let digest = |batches: &[(u64, &str, u64)]| -> anyhow::Result<Books> {
            let mut counts = Counts::default();
            for &(sequence, price, seconds) in batches {
                counts.add_batch(&batch(sequence, price, seconds)?);
            }
            Ok(counts.books)
        };
        let live = digest(&[(10, "100.0", 1), (11, "100.1", 2), (12, "100.2", 3)])?;
        for stored in [
            digest(&[(10, "100.0", 1), (12, "100.2", 3)])?,
            digest(&[(10, "100.0", 1), (11, "100.3", 2), (12, "100.2", 3)])?,
            digest(&[(10, "100.0", 1), (11, "100.1", 4), (12, "100.2", 3)])?,
        ] {
            assert_ne!(live, stored);
        }
        let pair = |first_seconds: u64| -> anyhow::Result<Books> {
            let mut counts = Counts::default();
            counts.add_batch(&OrderBookDeltas::new_checked(
                id,
                vec![
                    delta(
                        id,
                        BookAction::Update,
                        OrderSide::Buy,
                        "100.0",
                        0,
                        13,
                        first_seconds,
                    )?,
                    delta(
                        id,
                        BookAction::Update,
                        OrderSide::Sell,
                        "101.0",
                        crate::F_LAST,
                        13,
                        5,
                    )?,
                ],
            )?);
            Ok(counts.books)
        };
        assert_ne!(pair(4)?, pair(5)?, "an inner delta's time moved");
        Ok(())
    }

    fn book(
        sequence: u64,
        seconds: u64,
        bid: &str,
        ask: &str,
    ) -> anyhow::Result<Vec<OrderBookDelta>> {
        let id = instrument_id("BTC_USDT_Perp")?;
        let snapshot = nt_dex_aster::common::F_SNAPSHOT;
        Ok(vec![
            OrderBookDelta::clear(id, sequence, at(seconds), at(seconds)),
            delta(
                id,
                BookAction::Add,
                OrderSide::Buy,
                bid,
                snapshot,
                sequence,
                seconds,
            )?,
            delta(
                id,
                BookAction::Add,
                OrderSide::Sell,
                ask,
                snapshot | crate::F_LAST,
                sequence,
                seconds,
            )?,
        ])
    }

    fn update(sequence: u64, seconds: u64, flags: u8) -> anyhow::Result<OrderBookDelta> {
        let id = instrument_id("BTC_USDT_Perp")?;
        delta(
            id,
            BookAction::Update,
            OrderSide::Buy,
            "100.5",
            flags,
            sequence,
            seconds,
        )
    }

    fn framed(rows: Vec<OrderBookDelta>) -> anyhow::Result<usize> {
        let mut books = HashMap::<InstrumentId, BookCheck>::new();
        let mut batches = 0_usize;
        for row in rows {
            if books
                .entry(row.instrument_id)
                .or_default()
                .frame(row)?
                .is_some()
            {
                batches = batches.saturating_add(1);
            }
        }
        finish_books(books)?;
        Ok(batches)
    }

    fn scanned(rows: Vec<OrderBookDelta>) -> anyhow::Result<anyhow::Result<Scan>> {
        let root = tempfile::tempdir()?;
        let dir = root.path().to_str().context("temp path is not UTF-8")?;
        let data: Vec<Data> = rows.into_iter().map(Data::BookDelta).collect();
        crate::open_catalog(dir).write_data_enum(&data, None, None, None)?;
        Ok(scan(dir, 2, false))
    }

    #[test]
    fn book_checks_reject_broken_batches_and_crossed_books() -> anyhow::Result<()> {
        let id = instrument_id("BTC_USDT_Perp")?;
        let last = crate::F_LAST;
        let good = [
            book(10, 1, "100.0", "101.0")?,
            vec![update(11, 2, last)?],
            book(11, 3, "100.0", "101.0")?,
        ]
        .concat();
        let scan = scanned(good.clone())??;
        assert_eq!(
            scan.counts.get(&id).map(|counts| counts.books.batches),
            Some(3)
        );
        assert_eq!(framed(good)?, 3, "the replay framing keeps every batch");
        let cases = [
            (
                "update before the first snapshot",
                "update before the first snapshot",
                [vec![update(11, 1, last)?], book(12, 2, "100.0", "101.0")?].concat(),
            ),
            (
                "sequence repeated by an update",
                "did not increase",
                [book(10, 1, "100.0", "101.0")?, vec![update(10, 2, last)?]].concat(),
            ),
            (
                "sequence went back",
                "did not increase",
                [
                    book(10, 1, "100.0", "101.0")?,
                    book(9, 2, "100.0", "101.0")?,
                ]
                .concat(),
            ),
            (
                "Clear inside a batch",
                "Clear inside",
                [vec![update(10, 1, 0)?], book(10, 1, "100.0", "101.0")?].concat(),
            ),
            (
                "mixed sequences in a batch",
                "mixed sequences",
                [
                    book(10, 1, "100.0", "101.0")?,
                    vec![update(11, 2, 0)?, update(12, 2, last)?],
                ]
                .concat(),
            ),
            (
                "incomplete batch",
                "incomplete GRVT batch",
                [book(10, 1, "100.0", "101.0")?, vec![update(11, 2, 0)?]].concat(),
            ),
            (
                "crossed book",
                "crossed GRVT book",
                book(10, 1, "101.0", "100.0")?,
            ),
        ];
        for (name, reason, rows) in cases {
            let error = scanned(rows.clone())?
                .err()
                .map(|error| format!("{error:#}"));
            assert!(
                error.as_deref().is_some_and(|error| error.contains(reason)),
                "{name}: scan gave {error:?}"
            );
            if name != "crossed book" {
                let error = framed(rows).err().map(|error| format!("{error:#}"));
                assert!(
                    error.as_deref().is_some_and(|error| error.contains(reason)),
                    "{name}: replay framing gave {error:?}"
                );
            }
        }
        Ok(())
    }

    #[test]
    fn same_trade_compares_economics_and_minutes_need_klines() -> anyhow::Result<()> {
        let id = instrument_id("BTC_USDT_Perp")?;
        let trade = TradeTick::new(
            id,
            Price::from("100.0"),
            Quantity::from("0.000552948"),
            AggressorSide::Buy,
            TradeId::new("1-1"),
            UnixNanos::from(NANOSECONDS_IN_MINUTE),
            UnixNanos::from(NANOSECONDS_IN_MINUTE),
        );
        assert!(same_trade(&trade, &trade));
        for other in [
            TradeTick {
                aggressor_side: AggressorSide::Sell,
                ..trade
            },
            TradeTick {
                size: Quantity::from("0.000552949"),
                ..trade
            },
            TradeTick {
                price: Price::from("100.1"),
                ..trade
            },
            TradeTick {
                ts_event: UnixNanos::from(NANOSECONDS_IN_MINUTE + 1),
                ..trade
            },
        ] {
            assert!(!same_trade(&trade, &other));
        }
        let ours = BTreeMap::from([(1, 2), (3, 1)]);
        let theirs = BTreeMap::from([(1, 2), (3, 1)]);
        let candles = HashMap::from([(1, 2), (2, 0)]);
        assert_eq!(check_minutes(1..5, &ours, &theirs, &candles), (1, 1));
        Ok(())
    }

    #[test]
    fn clear_digest_ignores_the_null_order_precision() -> anyhow::Result<()> {
        let id = instrument_id("SOL_USDT_Perp")?;
        let live = OrderBookDelta::clear(id, 7, UnixNanos::from(7), UnixNanos::from(8));
        let mut stored = live;
        stored.order.price = Price::new(0.0, 2);
        stored.order.size = Quantity::new(0.0, 9);
        let digest = |delta: OrderBookDelta| -> anyhow::Result<u64> {
            let mut counts = Counts::default();
            counts.add_batch(&OrderBookDeltas::new_checked(id, vec![delta])?);
            Ok(counts.books.digest)
        };
        assert_eq!(digest(live)?, digest(stored)?);
        Ok(())
    }

    #[test]
    fn taps_count_bus_data_without_a_running_actor() {
        let live = Live::default();
        let taps = Taps::subscribe(&live);
        let id = InstrumentId::from("BTC_USDT_Perp.GRVT");
        let trade = TradeTick::new(
            id,
            Price::from("100.0"),
            Quantity::from("0.001"),
            AggressorSide::Buy,
            TradeId::new("1-1"),
            at(1),
            at(1),
        );
        let topic = MStr::topic("data.trades.GRVT.BTC_USDT_Perp").expect("topic");
        nautilus_common::msgbus::publish_trade(topic, &trade);
        taps.unsubscribe();
        nautilus_common::msgbus::publish_trade(topic, &trade);
        let counts = live.lock().map(|c| c.get(&id).map(|c| c.trades.rows));
        assert_eq!(counts.ok().flatten(), Some(1));
    }
}
