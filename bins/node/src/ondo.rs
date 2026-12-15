//! Opt-in Ondo market-data recording and deterministic catalog replay.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    fs::File,
    io::{BufRead, BufReader},
    path::Path,
    sync::{Arc, atomic::Ordering},
    time::Duration,
};

use crate::{
    replay::{Order, Replay},
    snapshot::{Mode, Observations, Observer, Snapshots},
};
use anyhow::Context;
use nautilus_core::{DurationNanos, UnixNanos, datetime::iso8601_to_unix_nanos};
use nautilus_model::{
    data::{Data, DataRef, NautilusDataType},
    identifiers::InstrumentId,
    instruments::{Instrument, InstrumentAny},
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

const STREAMS: &[NautilusDataType] = &[
    NautilusDataType::TradeTick,
    NautilusDataType::QuoteTick,
    NautilusDataType::OrderBookDelta,
];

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

    fn validate(&self, ids: &[InstrumentId]) -> anyhow::Result<()> {
        anyhow::ensure!(self.version == 1, "unsupported Ondo depth manifest version");
        anyhow::ensure!(
            self.depth_by_instrument
                .keys()
                .copied()
                .eq(ids.iter().copied()),
            "catalog markets differ from Ondo depth manifest"
        );
        anyhow::ensure!(
            self.depth_by_instrument
                .values()
                .flatten()
                .all(|&limit| limit <= MAX_BOOK_DEPTH),
            "invalid recorded Ondo depth"
        );
        Ok(())
    }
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
    let streaming = crate::record::fresh_streaming(catalog)?;
    let quarantined = config.quarantined.clone();
    let mut node = crate::record::node(
        "ONDO-RECORDER-001",
        streaming,
        config.debug_frames,
        Box::new(OndoDataClientFactory),
        Box::new(config),
    )?;
    let counts = Arc::new(Observations::default());
    node.add_actor(Observer::new(
        ids.clone(),
        recording.subscriptions(),
        Mode::Measure(Arc::clone(&counts)),
    ))?;
    recording.write(catalog)?;
    crate::record::run(&mut node, catalog, duration, &quarantined).await?;
    verify_recording(catalog, &ids, &counts)
}

fn verify_recording(
    catalog_dir: &str,
    ids: &[InstrumentId],
    counts: &Observations,
) -> anyhow::Result<()> {
    let mut catalog = crate::open_catalog(catalog_dir);
    let depth = RecordingDepth::read(catalog_dir)?.context("missing recording depth manifest")?;
    depth.validate(ids)?;
    let mut snapshots = Snapshots::changes(depth.subscriptions());
    let mut quote_coverage = HashSet::new();
    let (mut trades, mut quotes, mut books, mut rows) = (0_u64, 0_u64, 0_u64, 0_u64);
    crate::replay::definitions(&mut catalog, &ids.iter().copied().collect())?;
    crate::replay::scan_catalog(&mut catalog, STREAMS, |row| {
        anyhow::ensure!(
            depth.depth_by_instrument.contains_key(&row.instrument_id()),
            "unexpected Ondo market in catalog"
        );
        match row {
            DataRef::Trade(_) => trades = trades.saturating_add(1),
            DataRef::Quote(quote) => {
                quote_coverage.insert(quote.instrument_id);
                quotes = quotes.saturating_add(1);
            }
            DataRef::BookDeltas(book) => {
                snapshots.check(book)?;
                books = books.saturating_add(1);
                rows = rows.saturating_add(u64::try_from(book.deltas.len())?);
            }
            _ => anyhow::bail!("unexpected Ondo catalog row"),
        }
        Ok(())
    })?;
    snapshots.finish()?;
    anyhow::ensure!(
        quote_coverage.len() == ids.len(),
        "Ondo catalog is missing quotes"
    );
    anyhow::ensure!(
        trades != 0
            && trades == counts.trades.count()
            && quotes == counts.quotes.count()
            && books == counts.books.count()
            && rows == counts.book_rows.load(Ordering::Relaxed),
        "Ondo catalog counts differ from the live actor or contain no trades"
    );
    counts.trades.report(ONDO_PERPS, "trades");
    counts.quotes.report(ONDO_PERPS, "quotes");
    if !depth.subscriptions().is_empty() {
        counts.books.report(ONDO_PERPS, "depth");
    }
    Ok(())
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
    crate::record::fresh_directory(catalog)?;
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
    let replay = Replay::open(dir, ONDO_PERPS, STREAMS, Order::PerStream)?;
    let depth = if let Some(recording) = RecordingDepth::read(dir)? {
        recording.validate(&replay.ids)?;
        recording.subscriptions()
    } else {
        replay.book_ids.iter().map(|&id| (id, 0)).collect()
    };
    let total = crate::snapshot::replay(replay, Snapshots::changes(depth))?;
    log::info!("Replayed and matched {total} Ondo events");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use nautilus_model::{
        data::{BookOrder, OrderBookDelta, QuoteTick},
        enums::{BookAction, OrderSide},
        types::{Price, Quantity},
    };

    #[test]
    fn replay_preserves_per_market_depth_and_quote_only_markets() -> anyhow::Result<()> {
        let temp = tempfile::tempdir()?;
        let dir = temp.path().to_str().context("catalog path")?;
        let catalog = crate::open_catalog(dir);
        let id = instrument_id(DEFAULT_MARKET)?;
        let other = instrument_id("BTC-USD.P")?;
        let instruments = capture_instruments(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../crates/ondo-perps/test_data/markets.jsonl"
        ))?;
        catalog.write_instruments(
            instruments
                .into_iter()
                .filter(|item| [id, other].contains(&item.id()))
                .collect(),
        )?;
        let depth = RecordingDepth {
            version: 1,
            depth_by_instrument: BTreeMap::from([(id, Some(1)), (other, None)]),
        };
        depth.write(dir)?;
        let ts = UnixNanos::from(crate::replay::WINDOW_NS);
        let mut clear = OrderBookDelta::clear(id, 0, ts, ts);
        clear.flags &= !crate::F_LAST;
        let bid = OrderBookDelta::new_checked(
            id,
            BookAction::Add,
            BookOrder::new(
                OrderSide::Buy,
                Price::from("99.00"),
                Quantity::from("1.000"),
                0,
            ),
            crate::F_LAST,
            0,
            ts,
            ts,
        )?;
        let quote = QuoteTick::new_checked(
            other,
            Price::from("100.0"),
            Price::from("101.0"),
            Quantity::from("1.0000"),
            Quantity::from("2.0000"),
            ts,
            ts,
        )?;
        catalog.write_data_enum(
            &[
                Data::BookDelta(clear),
                Data::BookDelta(bid),
                Data::Quote(quote),
            ],
            None,
            None,
            None,
        )?;
        replay(dir)?;
        assert!(depth.validate(&[id]).is_err());
        Ok(())
    }
}
