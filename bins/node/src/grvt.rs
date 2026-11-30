//! GRVT public market data recording, incremental book checks and venue reconciliation.
//!
//! - `record-grvt` streams full-depth books, trades, quotes, mark/index and funding into a catalog.
//! - `check_books` rebuilds each book from its first snapshot, accepts a fresh Clear after a
//!   resubscription, and fails on crossed books, updates before a snapshot, or sequences that do
//!   not increase. A resubscription snapshot may repeat the last sequence when nothing changed.
//! - `reconcile` compares catalog trades with `trade_history` IDs and kline trade counts for every
//!   whole minute inside the recorded window.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    path::Path,
    time::Duration,
};

use anyhow::Context;
use log::LevelFilter;
use nautilus_common::{enums::Environment, logging::logger::LoggerConfig};
use nautilus_core::UnixNanos;
use nautilus_live::node::LiveNode;
use nautilus_model::{
    data::{NautilusDataType, OrderBookDelta, OrderBookDeltas},
    enums::{BookAction, BookType},
    identifiers::{InstrumentId, TraderId},
    orderbook::OrderBook,
};
use nt_dex_grvt::{
    GRVT, config::GrvtDataClientConfig, factories::GrvtDataClientFactory, http::GrvtHttpClient,
    instrument_id,
};

const DEFAULT_SYMBOLS: [&str; 3] = ["BTC_USDT_Perp", "ETH_USDT_Perp", "SOL_USDT_Perp"];
const MINUTE_NS: u64 = 60_000_000_000;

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
    node.add_actor(crate::ondo::Observer::recording(
        ids.iter().copied().collect(),
        0,
    ))?;
    node.add_actor(crate::qfex::reference::ReferenceFeeds::new(
        ids.iter().copied().collect(),
        Vec::new(),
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
    let catalog = crate::open_catalog(dir);
    for id in ids {
        catalog
            .query_first_timestamp(
                &NautilusDataType::OrderBookDelta.into(),
                Some(&id.to_string()),
            )?
            .with_context(|| format!("no GRVT book recorded for {id}"))?;
    }
    Ok(())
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
    let mut mismatches = 0_usize;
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
        let recorded: BTreeSet<String> = trades
            .iter()
            .filter(|trade| trade.instrument_id == id && (from..=to).contains(&trade.ts_event))
            .map(|trade| trade.trade_id.to_string())
            .collect();
        let venue: BTreeSet<String> = http
            .trades(spec, Some(from), Some(to), None)
            .await?
            .into_iter()
            .map(|trade| trade.trade_id.to_string())
            .collect();
        let bar_type = format!("{id}-1-MINUTE-LAST-EXTERNAL").parse()?;
        let candles = http
            .candles(spec, bar_type, Some(from), Some(to), None)
            .await?;
        let kline_trades: u64 = candles.iter().map(|candle| candle.trades).sum();
        let mut per_minute = BTreeMap::<u64, u64>::new();
        for trade in trades
            .iter()
            .filter(|trade| trade.instrument_id == id && (from..=to).contains(&trade.ts_event))
        {
            let count = per_minute.entry(minute(trade.ts_event)).or_default();
            *count = count.saturating_add(1);
        }
        let minute_mismatches = candles
            .iter()
            .filter(|candle| {
                per_minute
                    .get(&minute(candle.open_time))
                    .copied()
                    .unwrap_or_default()
                    != candle.trades
            })
            .count();
        let missing = venue.difference(&recorded).count();
        let extra = recorded.difference(&venue).count();
        println!(
            "  {id}: recorded {} trades, trade_history {}, missing {missing}, extra {extra}; \
             klines {} minutes with {kline_trades} trades, {minute_mismatches} minutes differ",
            recorded.len(),
            venue.len(),
            candles.len(),
        );
        mismatches = mismatches
            .saturating_add(missing)
            .saturating_add(extra)
            .saturating_add(minute_mismatches);
    }
    anyhow::ensure!(
        mismatches == 0,
        "{mismatches} GRVT reconciliation differences"
    );
    Ok(())
}
