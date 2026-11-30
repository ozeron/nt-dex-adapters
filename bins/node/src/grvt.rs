//! GRVT public market data recording, evidence checks, incremental book checks and venue
//! reconciliation.
//!
//! - `record-grvt` streams full-depth books, trades, quotes, mark/index and funding into a catalog.
//!   A recorder actor counts every live delivery per instrument and stream, and folds each book
//!   batch (sequence, time, actions, prices, sizes, flags) into a digest. A Clear contributes only
//!   its action and flags: the catalog stores its null order at the instrument precisions. The counts and digests
//!   are written to `grvt-evidence.json` and must equal what the catalog holds.
//! - `replay-grvt` requires that evidence, recomputes it from the catalog, and then replays the
//!   catalog through a backtest. A lost stream or a lost book batch fails both commands even when
//!   the remaining sequences still increase.
//! - `check_books` rebuilds each book from its first snapshot, accepts a fresh Clear after a
//!   resubscription, and fails on crossed books, updates before a snapshot, or sequences that do
//!   not increase. A resubscription snapshot may repeat the last sequence when nothing changed.
//! - `reconcile` compares every catalog trade with `trade_history` by ID, price, size, aggressor
//!   and event time, rejects duplicate catalog IDs, and compares kline trade counts for every whole
//!   minute in the window. A minute without a kline counts as a difference when either side has
//!   trades in it, and is reported as unverified otherwise.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    num::NonZeroUsize,
    path::Path,
    sync::{Arc, Mutex},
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
        FundingRateUpdate, IndexPriceUpdate, MarkPriceUpdate, OrderBookDelta, OrderBookDeltas,
        QuoteTick, TradeTick,
    },
    enums::{BookAction, BookType, OrderSide},
    identifiers::{ActorId, ClientId, InstrumentId, TraderId},
    orderbook::OrderBook,
};
use nt_dex_grvt::{
    GRVT, config::GrvtDataClientConfig, factories::GrvtDataClientFactory, http::GrvtHttpClient,
    instrument_id, rest::BarWindow,
};
use serde::{Deserialize, Serialize};

const DEFAULT_SYMBOLS: [&str; 3] = ["BTC_USDT_Perp", "ETH_USDT_Perp", "SOL_USDT_Perp"];
const MINUTE_NS: u64 = 60_000_000_000;
const EVIDENCE: &str = "grvt-evidence.json";
const FNV_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
const FNV_PRIME: u64 = 0x0100_0000_01b3;

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
struct Counts {
    trades: u64,
    quotes: u64,
    marks: u64,
    index: u64,
    funding: u64,
    book_rows: u64,
    book_batches: u64,
    book_digest: u64,
}

type Evidence = BTreeMap<String, Counts>;

fn fold(hash: u64, bytes: &[u8]) -> u64 {
    bytes
        .iter()
        .fold(hash, |h, &b| (h ^ u64::from(b)).wrapping_mul(FNV_PRIME))
}

fn add_batch(counts: &mut Counts, batch: &OrderBookDeltas) -> anyhow::Result<()> {
    if counts.book_batches == 0 {
        counts.book_digest = FNV_OFFSET;
    }
    let mut hash = fold(counts.book_digest, &batch.sequence.to_le_bytes());
    hash = fold(hash, &batch.ts_event.as_u64().to_le_bytes());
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
        hash = fold(hash, &delta.order.price.raw().to_le_bytes());
        hash = fold(hash, &delta.order.size.raw().to_le_bytes());
        hash = fold(
            hash,
            &[delta.order.price.precision, delta.order.size.precision],
        );
    }
    counts.book_digest = hash;
    counts.book_batches = counts.book_batches.saturating_add(1);
    counts.book_rows = counts
        .book_rows
        .saturating_add(u64::try_from(batch.deltas.len())?);
    Ok(())
}

#[derive(Debug)]
struct Recorder {
    core: DataActorCore,
    ids: Vec<InstrumentId>,
    evidence: Arc<Mutex<Evidence>>,
}

nautilus_actor!(Recorder);

impl Recorder {
    fn new(ids: Vec<InstrumentId>, evidence: Arc<Mutex<Evidence>>) -> Self {
        Self {
            core: DataActorCore::new(DataActorConfig {
                actor_id: Some(ActorId::from("GRVT-RECORDER")),
                log_events: false,
                log_commands: false,
            }),
            ids,
            evidence,
        }
    }

    fn count(
        &self,
        id: InstrumentId,
        add: impl FnOnce(&mut Counts) -> anyhow::Result<()>,
    ) -> anyhow::Result<()> {
        let mut evidence = self
            .evidence
            .lock()
            .map_err(|_| anyhow::anyhow!("GRVT evidence lock poisoned"))?;
        add(evidence.entry(id.to_string()).or_default())
    }
}

impl DataActor for Recorder {
    fn on_start(&mut self) -> anyhow::Result<()> {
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

    fn on_trade(&mut self, value: &TradeTick) -> anyhow::Result<()> {
        self.count(value.instrument_id, |c| {
            c.trades = c.trades.saturating_add(1);
            Ok(())
        })
    }

    fn on_quote(&mut self, value: &QuoteTick) -> anyhow::Result<()> {
        self.count(value.instrument_id, |c| {
            c.quotes = c.quotes.saturating_add(1);
            Ok(())
        })
    }

    fn on_book_deltas(&mut self, value: &OrderBookDeltas) -> anyhow::Result<()> {
        self.count(value.instrument_id, |c| add_batch(c, value))
    }

    fn on_mark_price(&mut self, value: &MarkPriceUpdate) -> anyhow::Result<()> {
        self.count(value.instrument_id, |c| {
            c.marks = c.marks.saturating_add(1);
            Ok(())
        })
    }

    fn on_index_price(&mut self, value: &IndexPriceUpdate) -> anyhow::Result<()> {
        self.count(value.instrument_id, |c| {
            c.index = c.index.saturating_add(1);
            Ok(())
        })
    }

    fn on_funding_rate(&mut self, value: &FundingRateUpdate) -> anyhow::Result<()> {
        self.count(value.instrument_id, |c| {
            c.funding = c.funding.saturating_add(1);
            Ok(())
        })
    }
}

fn catalog_evidence(dir: &str) -> anyhow::Result<Evidence> {
    let mut catalog = crate::open_catalog(dir);
    let mut evidence = Evidence::new();
    let mut bump = |id: InstrumentId, add: fn(&mut Counts) -> &mut u64| {
        let field = add(evidence.entry(id.to_string()).or_default());
        *field = field.saturating_add(1);
    };
    for row in catalog.trade_ticks(None, None, None)? {
        bump(row.instrument_id, |c| &mut c.trades);
    }
    for row in catalog.quote_ticks(None, None, None)? {
        bump(row.instrument_id, |c| &mut c.quotes);
    }
    for row in catalog.query::<MarkPriceUpdate>(None, None, None, None, None, true)? {
        bump(row.instrument_id, |c| &mut c.marks);
    }
    for row in catalog.query::<IndexPriceUpdate>(None, None, None, None, None, true)? {
        bump(row.instrument_id, |c| &mut c.index);
    }
    for row in catalog.funding_rates(None, None, None)? {
        bump(row.instrument_id, |c| &mut c.funding);
    }
    let (batches, _) = check_books(catalog.order_book_deltas(None, None, None)?)?;
    for batch in &batches {
        add_batch(
            evidence.entry(batch.instrument_id.to_string()).or_default(),
            batch,
        )?;
    }
    Ok(evidence)
}

fn compare(live: &Evidence, stored: &Evidence) -> anyhow::Result<()> {
    let mut differences = Vec::new();
    for id in live.keys().chain(stored.keys()).collect::<BTreeSet<_>>() {
        let (a, b) = (
            live.get(id).cloned().unwrap_or_default(),
            stored.get(id).cloned().unwrap_or_default(),
        );
        if a != b {
            differences.push(format!("{id}: live {a:?} catalog {b:?}"));
        }
    }
    anyhow::ensure!(
        differences.is_empty(),
        "GRVT catalog differs from the recording evidence:\n{}",
        differences.join("\n")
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
    let evidence = Arc::new(Mutex::new(Evidence::new()));
    node.add_actor(Recorder::new(
        ids.iter().copied().collect(),
        Arc::clone(&evidence),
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
    let live = evidence
        .lock()
        .map_err(|_| anyhow::anyhow!("GRVT evidence lock poisoned"))?
        .clone();
    verify_recording(dir, &ids, &live)
}

fn verify_recording(
    dir: &str,
    ids: &BTreeSet<InstrumentId>,
    live: &Evidence,
) -> anyhow::Result<()> {
    std::fs::write(
        Path::new(dir).join(EVIDENCE),
        serde_json::to_vec_pretty(live)?,
    )?;
    for id in ids {
        let counts = live.get(&id.to_string()).cloned().unwrap_or_default();
        anyhow::ensure!(
            counts.book_batches > 0
                && counts.quotes > 0
                && counts.marks > 0
                && counts.index > 0
                && counts.funding > 0,
            "GRVT recording is missing a live stream for {id}: {counts:?}"
        );
        if counts.trades == 0 {
            log::warn!("GRVT recorded no trades for {id}");
        }
    }
    compare(live, &catalog_evidence(dir)?)?;
    log::info!("GRVT catalog matches the live evidence: {live:?}");
    Ok(())
}

pub(crate) fn replay(dir: &str) -> anyhow::Result<()> {
    let path = Path::new(dir).join(EVIDENCE);
    let recorded: Evidence = serde_json::from_slice(
        &std::fs::read(&path)
            .with_context(|| format!("missing {}; record with record-grvt", path.display()))?,
    )?;
    compare(&recorded, &catalog_evidence(dir)?)?;
    crate::ondo::replay_venue(dir, GRVT)
}

#[derive(Debug, Default)]
pub(crate) struct BookStats {
    pub snapshots: usize,
    pub batches: usize,
    pub crossed: usize,
}

pub(crate) fn check_books(
    rows: Vec<OrderBookDelta>,
) -> anyhow::Result<(Vec<OrderBookDeltas>, BTreeMap<InstrumentId, BookStats>)> {
    let mut pending = HashMap::<InstrumentId, Vec<OrderBookDelta>>::new();
    let mut books = HashMap::new();
    let mut last_sequence = HashMap::<InstrumentId, u64>::new();
    let mut stats = BTreeMap::<InstrumentId, BookStats>::new();
    let mut result = Vec::new();
    for row in rows {
        let id = row.instrument_id;
        let batch = pending.entry(id).or_default();
        anyhow::ensure!(
            batch.is_empty() || row.action != BookAction::Clear,
            "Clear inside a GRVT batch for {id}"
        );
        anyhow::ensure!(
            batch
                .first()
                .is_none_or(|first| first.sequence == row.sequence),
            "mixed sequences inside a GRVT batch for {id}"
        );
        batch.push(row);
        if row.flags & crate::F_LAST == 0 {
            continue;
        }
        let deltas = OrderBookDeltas::new_checked(id, std::mem::take(batch))?;
        let snapshot = deltas
            .deltas
            .first()
            .is_some_and(|delta| delta.action == BookAction::Clear);
        anyhow::ensure!(
            snapshot || books.contains_key(&id),
            "GRVT update before the first snapshot for {id}"
        );
        anyhow::ensure!(
            last_sequence
                .insert(id, deltas.sequence)
                .is_none_or(|previous| previous < deltas.sequence
                    || (snapshot && previous == deltas.sequence)),
            "GRVT book sequence did not increase for {id} at {}",
            deltas.sequence
        );
        let book = books
            .entry(id)
            .or_insert_with(|| OrderBook::new(id, BookType::L2_MBP));
        book.apply_deltas(&deltas)?;
        let entry = stats.entry(id).or_default();
        entry.batches = entry.batches.saturating_add(1);
        if snapshot {
            entry.snapshots = entry.snapshots.saturating_add(1);
        }
        if let (Some(bid), Some(ask)) = (book.best_bid_price(), book.best_ask_price())
            && bid >= ask
        {
            entry.crossed = entry.crossed.saturating_add(1);
        }
        result.push(deltas);
    }
    anyhow::ensure!(
        pending.values().all(Vec::is_empty),
        "incomplete GRVT batch in catalog"
    );
    let crossed: usize = stats.values().map(|entry| entry.crossed).sum();
    for (id, entry) in &stats {
        log::info!(
            "GRVT {id}: {} book batches, {} snapshots, {} crossed",
            entry.batches,
            entry.snapshots,
            entry.crossed
        );
    }
    anyhow::ensure!(crossed == 0, "{crossed} crossed GRVT book states");
    Ok((result, stats))
}

fn minute(ts: UnixNanos) -> u64 {
    ts.as_u64() / MINUTE_NS
}

pub(crate) async fn reconcile(dir: &str) -> anyhow::Result<()> {
    let mut catalog = crate::open_catalog(dir);
    let trades = catalog.trade_ticks(None, None, None)?;
    let deltas = catalog.order_book_deltas(None, None, None)?;
    let window_start = deltas
        .iter()
        .map(|delta| delta.ts_init)
        .min()
        .context("catalog has no GRVT books")?;
    let window_end = deltas
        .iter()
        .map(|delta| delta.ts_init)
        .max()
        .context("catalog has no GRVT books")?;
    let first_minute = minute(window_start).saturating_add(1);
    let end_minute = minute(window_end);
    anyhow::ensure!(
        end_minute > first_minute,
        "recording is shorter than one whole minute"
    );
    let from = UnixNanos::from(first_minute.saturating_mul(MINUTE_NS));
    let to = UnixNanos::from(end_minute.saturating_mul(MINUTE_NS).saturating_sub(1));
    let config = GrvtDataClientConfig::default();
    let http = GrvtHttpClient::new(&config.url_http, config.io_timeout_secs)?;
    let specs: HashMap<_, _> = http
        .instruments()
        .await?
        .into_iter()
        .map(|listing| (listing.spec.id, listing.spec))
        .collect();
    let ids: BTreeSet<InstrumentId> = deltas.iter().map(|delta| delta.instrument_id).collect();
    let mut differences = 0_usize;
    println!(
        "reconciling {} whole minutes from {} to {}",
        end_minute.saturating_sub(first_minute),
        from.to_rfc3339(),
        to.to_rfc3339()
    );
    for id in ids {
        let spec = *specs
            .get(&id)
            .with_context(|| format!("unknown GRVT {id}"))?;
        differences = differences.saturating_add(
            reconcile_instrument(&http, spec, &trades, first_minute..end_minute).await?,
        );
    }
    anyhow::ensure!(
        differences == 0,
        "{differences} GRVT reconciliation differences"
    );
    Ok(())
}

async fn reconcile_instrument(
    http: &GrvtHttpClient,
    spec: nt_dex_grvt::parse::TickSpec,
    trades: &[TradeTick],
    minutes: std::ops::Range<u64>,
) -> anyhow::Result<usize> {
    let id = spec.id;
    let (first_minute, end_minute) = (minutes.start, minutes.end);
    let from = UnixNanos::from(first_minute.saturating_mul(MINUTE_NS));
    let to = UnixNanos::from(end_minute.saturating_mul(MINUTE_NS).saturating_sub(1));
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
    let venue: BTreeMap<String, TradeTick> = http
        .trades(spec, Some(from), Some(to), None)
        .await?
        .into_iter()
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
    let bar_type = format!("{id}-1-MINUTE-LAST-EXTERNAL").parse()?;
    let candles: HashMap<u64, u64> = http
        .candles(
            spec,
            bar_type,
            (Some(from), Some(to)),
            None,
            BarWindow::Open,
        )
        .await?
        .into_iter()
        .map(|candle| (minute(candle.open_time), candle.trades))
        .collect();
    let ours = by_minute(recorded.iter().map(|trade| trade.ts_event));
    let theirs = by_minute(venue.values().map(|trade| trade.ts_event));
    let (minute_differences, unverified) =
        check_minutes(first_minute..end_minute, &ours, &theirs, &candles);
    println!(
        "  {id}: recorded {} trades ({duplicates} duplicate IDs), trade_history {}, \
         missing {missing}, extra {extra}, changed {changed}; klines {} of {} minutes, \
         {minute_differences} differ, {unverified} without a kline and without trades",
        recorded.len(),
        venue.len(),
        candles.len(),
        end_minute.saturating_sub(first_minute),
    );
    Ok(duplicates
        .saturating_add(missing)
        .saturating_add(extra)
        .saturating_add(changed)
        .saturating_add(minute_differences))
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
    minutes: std::ops::Range<u64>,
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
        data::BookOrder,
        enums::AggressorSide,
        identifiers::TradeId,
        types::{Price, Quantity},
    };

    use super::*;

    fn batch(id: InstrumentId, sequence: u64, price: &str) -> anyhow::Result<OrderBookDeltas> {
        let order = BookOrder::new(
            OrderSide::Buy,
            price.parse().map_err(anyhow::Error::msg)?,
            Quantity::from("1.000000000"),
            0,
        );
        let delta = OrderBookDelta::new(
            id,
            BookAction::Update,
            order,
            crate::F_LAST,
            sequence,
            UnixNanos::from(sequence),
            UnixNanos::from(sequence),
        );
        OrderBookDeltas::new_checked(id, vec![delta])
    }

    #[test]
    fn evidence_catches_a_lost_batch_a_changed_level_and_a_lost_stream() -> anyhow::Result<()> {
        let id = instrument_id("BTC_USDT_Perp")?;
        let mut live = Counts {
            marks: 5,
            ..Counts::default()
        };
        for (sequence, price) in [(10, "100.0"), (11, "100.1"), (12, "100.2")] {
            add_batch(&mut live, &batch(id, sequence, price)?)?;
        }
        let evidence = |counts: &Counts| Evidence::from([(id.to_string(), counts.clone())]);
        let mut lost = Counts {
            marks: 5,
            ..Counts::default()
        };
        for (sequence, price) in [(10, "100.0"), (12, "100.2")] {
            add_batch(&mut lost, &batch(id, sequence, price)?)?;
        }
        let mut changed = Counts {
            marks: 5,
            ..Counts::default()
        };
        for (sequence, price) in [(10, "100.0"), (11, "100.3"), (12, "100.2")] {
            add_batch(&mut changed, &batch(id, sequence, price)?)?;
        }
        let no_marks = Counts {
            marks: 0,
            ..live.clone()
        };
        assert!(compare(&evidence(&live), &evidence(&live)).is_ok());
        for stored in [lost, changed, no_marks] {
            assert!(compare(&evidence(&live), &evidence(&stored)).is_err());
        }
        Ok(())
    }

    #[test]
    fn reconcile_flags_changed_economics_and_unverifiable_minutes() -> anyhow::Result<()> {
        let id = instrument_id("BTC_USDT_Perp")?;
        let trade = TradeTick::new(
            id,
            Price::from("100.0"),
            Quantity::from("0.000552948"),
            AggressorSide::Buy,
            TradeId::new("1-1"),
            UnixNanos::from(MINUTE_NS),
            UnixNanos::from(MINUTE_NS),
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
                ts_event: UnixNanos::from(MINUTE_NS + 1),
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
            add_batch(&mut counts, &OrderBookDeltas::new_checked(id, vec![delta])?)?;
            Ok(counts.book_digest)
        };
        assert_eq!(digest(live)?, digest(stored)?);
        Ok(())
    }
}
