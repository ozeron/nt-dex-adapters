//! Replays a raw capture from `scripts/capture_risex.py` through the parsers.
//!
//! Every book update must match the venue checksum, no rebuilt book may cross, and every
//! streamed trade must appear with the same price, size and aggressor in the venue's REST trade
//! history saved at the end of the capture. Metadata rows without a raw frame (`interruption`,
//! `checksum_mismatch`) are read before any decoding. Each connection covers the blocks from its
//! first frame after the `trades` acknowledgement to its last frame; a venue trade the stream
//! missed strictly inside that span was lost while a socket was live and fails the test. One
//! between spans fell in a reconnect gap and is only reported, since the client does not read
//! missed trades back. Venue trades before the first or after the last streamed block lie outside
//! the capture. The capture is `$RISEX_CAPTURE`, or the newest
//! `.jsonl.gz` file in `captures/risex/`. With neither present the capture test passes without
//! checking anything; a synthetic capture built from the fixtures always runs.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    clippy::print_stderr,
    clippy::too_many_lines,
    reason = "test code"
)]

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    fs,
    io::{BufRead, BufReader, Write},
    ops::RangeInclusive,
    path::{Path, PathBuf},
    sync::atomic::{AtomicUsize, Ordering},
};

use flate2::{Compression, read::GzDecoder, write::GzEncoder};
use nautilus_core::UnixNanos;
use nt_dex_risex::parse::{self, Envelope, MarketSpec, Mirror, VenueTrade};
use serde::Deserialize;

#[derive(Deserialize)]
struct Row {
    ts_recv_ns: u64,
    connection: Option<u64>,
    channel: String,
    #[serde(default)]
    raw: Option<String>,
}

#[derive(Debug, Default)]
struct Report {
    connections: usize,
    interruptions: usize,
    updates: u64,
    checked: u64,
    skipped: u64,
    failures: u64,
    venue_mismatches: u64,
    crossed: u64,
    quotes: u64,
    prices: u64,
    rates: u64,
    streamed: usize,
    history: usize,
    identical: usize,
    outside: usize,
    missed_in_gaps: usize,
    missed_while_live: usize,
    seconds: u64,
}

fn capture_path() -> Option<PathBuf> {
    if let Ok(path) = std::env::var("RISEX_CAPTURE") {
        return Some(PathBuf::from(path));
    }
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../captures/risex");
    let mut files: Vec<PathBuf> = fs::read_dir(dir)
        .ok()?
        .filter_map(|entry| Some(entry.ok()?.path()))
        .filter(|path| path.to_string_lossy().ends_with(".jsonl.gz"))
        .collect();
    files.sort();
    files.pop()
}

fn replay(path: &Path) -> Report {
    let reader = BufReader::new(GzDecoder::new(fs::File::open(path).unwrap()));
    let mut specs: HashMap<u32, MarketSpec> = HashMap::new();
    let mut books: HashMap<(u64, u32), Mirror> = HashMap::new();
    let mut spans: BTreeMap<u64, RangeInclusive<u64>> = BTreeMap::new();
    let mut trading: HashSet<u64> = HashSet::new();
    let mut report = Report::default();
    let mut streamed: BTreeMap<_, VenueTrade> = BTreeMap::new();
    let mut history: BTreeMap<_, VenueTrade> = BTreeMap::new();
    let mut first_ts = None;
    let mut last_ts = 0;
    for line in reader.lines() {
        let row: Row = serde_json::from_str(&line.unwrap()).unwrap();
        let received = UnixNanos::from(row.ts_recv_ns);
        match row.channel.as_str() {
            "interruption" => {
                report.interruptions += 1;
                continue;
            }
            "checksum_mismatch" => {
                report.venue_mismatches += 1;
                continue;
            }
            _ => {}
        }
        let Some(raw) = row.raw else {
            continue;
        };
        match row.channel.as_str() {
            "markets" => {
                specs = parse::markets(raw.as_bytes(), received)
                    .unwrap()
                    .into_iter()
                    .map(|listing| (listing.spec.market_id, listing.spec))
                    .collect();
                continue;
            }
            "rest_trades" => {
                let value: serde_json::Value = serde_json::from_str(&raw).unwrap();
                let market: u32 = value["data"]["market_id"]
                    .as_str()
                    .unwrap()
                    .parse()
                    .unwrap();
                for trade in parse::rest_trades(raw.as_bytes(), specs[&market], received).unwrap() {
                    history.insert(trade.tick.trade_id, trade);
                }
                continue;
            }
            _ => {}
        }
        let connection = row.connection.unwrap_or_default();
        first_ts.get_or_insert(row.ts_recv_ns);
        last_ts = row.ts_recv_ns;
        let frame: Envelope = serde_json::from_str(&raw).unwrap();
        if frame.kind == Some("subscribed") && frame.channel == Some("trades") {
            trading.insert(connection);
        }
        if let Some(block) = frame.block_number
            && trading.contains(&connection)
        {
            spans
                .entry(connection)
                .and_modify(|span| {
                    *span = (*span.start()).min(block)..=(*span.end()).max(block);
                })
                .or_insert(block..=block);
        }
        match (frame.channel, frame.kind) {
            (Some("orderbook"), Some(kind @ ("snapshot" | "update"))) => {
                let market = frame.market().unwrap();
                let key = (connection, market);
                if kind == "snapshot" {
                    books.insert(key, Mirror::default());
                }
                let Some(mirror) = books.get_mut(&key) else {
                    report.skipped += 1;
                    continue;
                };
                report.updates += 1;
                match mirror.apply(specs[&market], &frame, received) {
                    Ok(update) => {
                        report.checked += u64::from(frame.checksum.is_some());
                        report.quotes += u64::from(update.quote.is_some());
                        if let (Some(bid), Some(ask)) = (mirror.best_bid(), mirror.best_ask())
                            && bid >= ask
                        {
                            report.crossed += 1;
                        }
                    }
                    Err(error) => {
                        eprintln!("book {market} on connection {connection}: {error:#}");
                        report.failures += 1;
                        books.remove(&key);
                    }
                }
            }
            (Some("trades"), Some("update")) => {
                let market = frame.market().unwrap();
                let trade = parse::trade(specs[&market], &frame, received).unwrap();
                let id = trade.tick.trade_id;
                assert!(
                    streamed.insert(id, trade).is_none(),
                    "duplicate streamed trade {id}"
                );
            }
            (Some("oracle"), Some("update")) => {
                report.prices +=
                    u64::try_from(parse::oracle(&specs, &frame, received).unwrap().len())
                        .unwrap_or(u64::MAX);
            }
            (Some("expected_funding_rate"), Some("update")) => {
                report.rates +=
                    u64::try_from(parse::funding(&specs, &frame, received).unwrap().len())
                        .unwrap_or(u64::MAX);
            }
            _ => {}
        }
    }
    report.connections = spans.len();
    report.seconds = (last_ts - first_ts.unwrap_or(last_ts)) / 1_000_000_000;
    report.streamed = streamed.len();
    report.history = history.len();
    report.identical = streamed
        .iter()
        .filter(|(id, trade)| history.get(*id).is_some_and(|venue| same(venue, trade)))
        .count();
    let first = spans.values().map(|span| *span.start()).min().unwrap_or(0);
    let last = spans.values().map(|span| *span.end()).max().unwrap_or(0);
    for (id, trade) in &history {
        if streamed.contains_key(id) {
            continue;
        }
        let live = spans
            .values()
            .any(|span| trade.block > *span.start() && trade.block < *span.end());
        if live {
            eprintln!("missed while live: {id} at block {}", trade.block);
            report.missed_while_live += 1;
        } else if trade.block < first || trade.block > last {
            report.outside += 1;
        } else {
            eprintln!("missed in a gap: {id} at block {}", trade.block);
            report.missed_in_gaps += 1;
        }
    }
    report
}

fn same(venue: &VenueTrade, trade: &VenueTrade) -> bool {
    venue.venue_id == trade.venue_id
        && venue.tick.price == trade.tick.price
        && venue.tick.size == trade.tick.size
        && venue.tick.aggressor_side == trade.tick.aggressor_side
        && venue.tick.instrument_id == trade.tick.instrument_id
}

fn check(report: &Report) {
    assert_eq!(report.failures, report.venue_mismatches);
    assert_eq!(report.crossed, 0);
    assert_eq!(
        report.identical, report.streamed,
        "streamed trades absent from venue history"
    );
    assert_eq!(
        report.missed_while_live, 0,
        "trades lost while a socket was live"
    );
}

#[test]
fn capture_rebuilds_books_and_reconciles_trades() {
    let Some(path) = capture_path() else {
        eprintln!("no RISEx capture; skipping");
        return;
    };
    let report = replay(&path);
    eprintln!("{}: {report:?}", path.display());
    check(&report);
}

fn fixture(name: &str) -> Vec<String> {
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("test_data");
    fs::read_to_string(dir.join(name))
        .unwrap()
        .lines()
        .map(str::to_owned)
        .collect()
}

static NEXT: AtomicUsize = AtomicUsize::new(0);

fn synthetic(extra: &[String]) -> PathBuf {
    let mut rows = fixture("markets.jsonl");
    let acks = fixture("startup-subscribed.jsonl");
    rows.extend(acks.iter().cloned());
    rows.extend(fixture("startup-orderbook.jsonl"));
    rows.push(
        r#"{"ts_recv_ns":1795977295000000000,"source":"wss://ws.rise.trade/ws","connection":0,"channel":"interruption","reason":"connection reset"}"#
            .to_owned(),
    );
    rows.extend(
        acks.iter()
            .map(|row| row.replace(r#""connection":0"#, r#""connection":1"#)),
    );
    rows.extend(fixture("reconnect-orderbook.jsonl"));
    rows.extend(
        fixture("trades.jsonl")
            .into_iter()
            .filter(|row| row.contains(r#"\"market_id\":\"2\""#)),
    );
    rows.extend(extra.iter().cloned());
    rows.extend(fixture("rest-trades.jsonl"));
    let path = std::env::temp_dir().join(format!(
        "risex-synthetic-{}-{}.jsonl.gz",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    let mut encoder = GzEncoder::new(fs::File::create(&path).unwrap(), Compression::fast());
    for row in rows {
        writeln!(encoder, "{row}").unwrap();
    }
    encoder.finish().unwrap();
    path
}

#[test]
fn interruption_rows_mark_reconnect_gaps() {
    let path = synthetic(&[]);
    let report = replay(&path);
    fs::remove_file(&path).unwrap();
    eprintln!("{report:?}");
    assert_eq!(report.interruptions, 1);
    assert_eq!(report.connections, 2);
    assert!(
        report.missed_in_gaps > 0,
        "trades after the last frame fall in a gap"
    );
    check(&report);

    let history: serde_json::Value =
        serde_json::from_str(&fixture("rest-trades.jsonl")[0]).unwrap();
    let raw: serde_json::Value = serde_json::from_str(history["raw"].as_str().unwrap()).unwrap();
    let last = &raw["data"]["trades"][0];
    let frame = serde_json::json!({"channel":"trades","type":"update","market_id":"2",
        "data":{"id":last["id"],"maker_side":0,"price":last["price"],"size":last["size"]},
        "block_number":last["block_number"].as_str().unwrap().parse::<u64>().unwrap(),
        "log_index":last["log_index"].as_str().unwrap().parse::<u64>().unwrap(),
        "worker_timestamp":"1795977311000000000"});
    let row = serde_json::json!({"ts_recv_ns":1_795_977_312_000_000_000_u64,"source":"wss://ws.rise.trade/ws",
        "connection":1,"channel":"trades","raw":frame.to_string()});
    let path = synthetic(&[row.to_string()]);
    let report = replay(&path);
    fs::remove_file(&path).unwrap();
    assert!(
        report.missed_while_live > 0,
        "a later frame on the same connection puts the missed trades inside a live span"
    );
}

#[test]
fn rows_without_raw_are_not_decoded() {
    let row: Row = serde_json::from_str(
        r#"{"ts_recv_ns":1,"connection":0,"channel":"interruption","reason":"timeout"}"#,
    )
    .unwrap();
    assert!(row.raw.is_none());
}
