//! Replay archived public Kuru frames through the production decoder and sparse-chain rules.
//! It is a crate test module so it can use crate-private decoders without widening the public
//! API. Run it with `KURU_CAPTURE=<gzip> cargo test -p nt-dex-kuru --lib capture_replay --
//! --ignored`. Only complete JSONL lines are consumed;
//! an unfinished gzip member is allowed only at EOF. Depth cuts before the first bootstrap
//! are reported as missing coverage. A depth cut must match exactly when the next book frame is
//! a delta linked to the rebuilt book, because then no book event lies between them. A cut
//! followed by a fresh snapshot (a dead or rotated socket) or by the end of the capture has
//! no such proof: venue events may have been missed. These are counted as unlinked, matched
//! or unverifiable, and never fail the test.

#![allow(
    clippy::arithmetic_side_effects,
    clippy::print_stderr,
    reason = "bounded replay counters and timestamps"
)]

use std::{
    collections::{BTreeMap, BTreeSet, HashMap, VecDeque},
    fs::File,
    io::{BufRead, BufReader, Read},
    path::Path,
};

use anyhow::Context;
use flate2::read::GzDecoder;
use nautilus_core::UnixNanos;
use nautilus_model::{enums::BookType, orderbook::OrderBook};
use rust_decimal::Decimal;
use serde::Deserialize;

use crate::{
    common::{Address, MarketSpec},
    fixtures,
    parse::{self, Body, Snapshot},
    sync::{Chain, Step},
};

type Levels = (Vec<(Decimal, Decimal)>, Vec<(Decimal, Decimal)>);
type GapKey = (u64, Address, String, u64);

#[derive(Debug, Deserialize)]
struct Row {
    ts_recv_ns: u64,
    source: String,
    connection: Option<u64>,
    channel: String,
    raw: Option<String>,
    raw_hex: Option<String>,
    #[serde(default)]
    sent: bool,
    market: Option<String>,
    topic: Option<String>,
    seq: Option<u64>,
}

fn rows(
    path: &Path,
    length: u64,
    mut visit: impl FnMut(Row) -> anyhow::Result<()>,
) -> anyhow::Result<bool> {
    let mut reader = BufReader::new(GzDecoder::new(File::open(path)?.take(length)));
    let mut line = String::new();
    loop {
        line.clear();
        match reader.read_line(&mut line) {
            Ok(0) => return Ok(true),
            Ok(_) if line.ends_with('\n') => visit(serde_json::from_str(&line)?)?,
            Ok(_) => return Ok(false),
            Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(false),
            Err(error) => return Err(error.into()),
        }
    }
}

fn levels(book: &OrderBook) -> Levels {
    (
        book.bids_as_map(None).into_iter().collect(),
        book.asks_as_map(None).into_iter().collect(),
    )
}

fn snapshot_levels(snapshot: &Snapshot, spec: &MarketSpec) -> anyhow::Result<Levels> {
    let mut book = OrderBook::new(spec.id, BookType::L2_MBP);
    book.apply_deltas(&snapshot.deltas(spec, snapshot.seq, UnixNanos::default())?)?;
    Ok(levels(&book))
}

struct Checkpoint {
    epoch: u64,
    seq: u64,
    levels: Levels,
}

struct Market {
    spec: MarketSpec,
    book: OrderBook,
    cut: Option<(u64, u64)>,
    checkpoints: VecDeque<Checkpoint>,
    trades: BTreeMap<String, nautilus_model::data::TradeTick>,
    rest: BTreeMap<String, nautilus_model::data::TradeTick>,
    rest_complete: bool,
    first: Option<u64>,
    snapshots: usize,
    deltas: usize,
    quotes: usize,
    matched: usize,
    boundary: usize,
    unlinked_matched: usize,
    unlinked_unverified: usize,
}

impl Market {
    fn new(spec: MarketSpec) -> Self {
        Self {
            book: OrderBook::new(spec.id, BookType::L2_MBP),
            spec,
            cut: None,
            checkpoints: VecDeque::new(),
            trades: BTreeMap::new(),
            rest: BTreeMap::new(),
            rest_complete: false,
            first: None,
            snapshots: 0,
            deltas: 0,
            quotes: 0,
            matched: 0,
            boundary: 0,
            unlinked_matched: 0,
            unlinked_unverified: 0,
        }
    }

    fn before(&mut self, epoch: u64, next: u64, linked: bool) -> anyhow::Result<()> {
        while self
            .checkpoints
            .front()
            .is_some_and(|c| c.epoch == epoch && c.seq < next)
        {
            let checkpoint = self.checkpoints.pop_front().context("checkpoint")?;
            let exact = self.cut == Some((epoch, checkpoint.seq));
            let covered = self
                .cut
                .is_some_and(|(e, s)| e == epoch && s <= checkpoint.seq);
            if covered && !linked && !exact {
                if levels(&self.book) == checkpoint.levels {
                    self.unlinked_matched += 1;
                } else {
                    eprintln!(
                        "{} checkpoint {} after cut {:?} has no linked successor; unverifiable",
                        self.spec.id, checkpoint.seq, self.cut
                    );
                    self.unlinked_unverified += 1;
                }
            } else if covered {
                anyhow::ensure!(
                    levels(&self.book) == checkpoint.levels,
                    "{} checkpoint {} differs: replay {:?}, REST {:?}",
                    self.spec.id,
                    checkpoint.seq,
                    levels(&self.book),
                    checkpoint.levels
                );
                self.matched += 1;
            } else {
                eprintln!(
                    "{} uncovered initial checkpoint {} before {:?}",
                    self.spec.id, checkpoint.seq, self.cut
                );
                self.boundary += 1;
            }
        }
        Ok(())
    }

    fn check_book(&self) -> anyhow::Result<()> {
        if let (Some(bid), Some(ask)) = (self.book.best_bid_price(), self.book.best_ask_price()) {
            anyhow::ensure!(
                bid < ask,
                "{} crossed at {:?}: {bid} >= {ask}",
                self.spec.id,
                self.cut
            );
        }
        Ok(())
    }

    fn reconcile(&self, last: u64) -> anyhow::Result<()> {
        let second = 1_000_000_000;
        let start = self
            .first
            .context("no trade subscription")?
            .div_ceil(second);
        let end = (last / second).saturating_sub(1);
        let select = |trades: &BTreeMap<String, nautilus_model::data::TradeTick>| -> BTreeMap<String, String> {
            trades.iter().filter(|(_, t)| (start..=end).contains(&(t.ts_event.as_u64() / second)))
                .map(|(id, t)| (id.clone(), format!("{}|{}|{}|{}", t.price, t.size, t.aggressor_side, t.ts_event))).collect()
        };
        let ours = select(&self.trades);
        if self.rest_complete {
            let rest = select(&self.rest);
            anyhow::ensure!(
                ours == rest,
                "{} trades {start}..={end}: missing {:?}, extra {:?}",
                self.spec.id,
                rest,
                ours
            );
            eprintln!(
                "{} REST trades matched {} ({start}..={end})",
                self.spec.id,
                ours.len()
            );
        } else {
            eprintln!(
                "{} REST trades pending; captured {} complete-second fills",
                self.spec.id,
                ours.len()
            );
        }
        Ok(())
    }
}

#[derive(Default)]
struct Replay {
    markets: HashMap<Address, Market>,
    requested: BTreeSet<Address>,
    chains: HashMap<(u64, u64), Chain>,
    gaps: BTreeSet<GapKey>,
    observed_gaps: BTreeSet<GapKey>,
    resumes: usize,
    duplicates: usize,
    interruptions: usize,
    last: u64,
}

impl Replay {
    fn selected_markets(&mut self) -> Vec<&mut Market> {
        self.markets
            .iter_mut()
            .filter(|(address, _)| self.requested.contains(address))
            .map(|(_, market)| market)
            .collect()
    }

    fn inventory(&mut self, row: Row) -> anyhow::Result<()> {
        match row.channel.as_str() {
            "markets" => {
                for listing in parse::markets(
                    row.raw.context("markets body")?.as_bytes(),
                    row.ts_recv_ns.into(),
                )?
                .listings
                {
                    self.markets
                        .insert(listing.spec.address, Market::new(listing.spec));
                }
            }
            "depth" => {
                let (epoch, snapshot) =
                    parse::rest_depth(row.raw.context("depth body")?.as_bytes())?;
                let market = self
                    .markets
                    .get_mut(&snapshot.market)
                    .context("depth market")?;
                market.checkpoints.push_back(Checkpoint {
                    epoch,
                    seq: snapshot.seq,
                    levels: snapshot_levels(&snapshot, &market.spec)?,
                });
            }
            "gap" => {
                self.gaps.insert((
                    row.connection.context("gap connection")?,
                    Address::parse(&row.market.context("gap market")?)?,
                    row.topic.context("gap topic")?,
                    row.seq.context("gap seq")?,
                ));
            }
            "interruption" => self.interruptions += 1,
            "rest_trades" => {
                let address = self
                    .markets
                    .keys()
                    .find(|a| row.source.contains(&a.to_string()))
                    .copied()
                    .context("REST market")?;
                let market = self.markets.get_mut(&address).context("REST market")?;
                let page = parse::rest_trades(
                    row.raw.context("REST body")?.as_bytes(),
                    &market.spec,
                    row.ts_recv_ns.into(),
                )?;
                market.rest_complete = page.next.is_none();
                for (_, tick) in page.trades {
                    anyhow::ensure!(
                        !market.rest.contains_key(&tick.trade_id.to_string()),
                        "duplicate REST trade {}",
                        tick.trade_id
                    );
                    market.rest.insert(tick.trade_id.to_string(), tick);
                }
            }
            _ => {}
        }
        Ok(())
    }

    fn subscription(&mut self, row: &Row) -> anyhow::Result<()> {
        let value: serde_json::Value =
            serde_json::from_str(row.raw.as_deref().context("subscription body")?)?;
        if value.get("op").and_then(serde_json::Value::as_str) != Some("sub") {
            return Ok(());
        }
        self.requested.insert(Address::parse(
            value
                .get("m")
                .and_then(serde_json::Value::as_str)
                .context("subscription market")?,
        )?);
        let sub = value
            .get("id")
            .and_then(serde_json::Value::as_u64)
            .context("subscription id")?;
        let chain = match (
            value.get("feedEpoch").and_then(serde_json::Value::as_u64),
            value.get("seq").and_then(serde_json::Value::as_u64),
        ) {
            (Some(epoch), Some(seq)) => {
                if row.channel == "l2Delta@f" {
                    let address = Address::parse(
                        value
                            .get("m")
                            .and_then(serde_json::Value::as_str)
                            .context("resume market")?,
                    )?;
                    let market = self.markets.get(&address).context("resume market")?;
                    anyhow::ensure!(
                        market.cut == Some((epoch, seq)),
                        "{} resume cursor differs from rebuilt book {:?}",
                        market.spec.id,
                        market.cut
                    );
                }
                self.resumes += 1;
                Chain::anchored(epoch, seq)
            }
            _ => Chain::open(),
        };
        self.chains.insert(
            (row.connection.context("subscription connection")?, sub),
            chain,
        );
        if row.channel == "trades@f" {
            let market = Address::parse(
                value
                    .get("m")
                    .and_then(serde_json::Value::as_str)
                    .context("subscription market")?,
            )?;
            self.markets
                .get_mut(&market)
                .context("subscription market")?
                .first
                .get_or_insert(row.ts_recv_ns);
        }
        Ok(())
    }

    fn frame(&mut self, row: Row) -> anyhow::Result<()> {
        if row.sent {
            return self.subscription(&row);
        }
        let Some(raw) = row.raw_hex else {
            return Ok(());
        };
        let frame = parse::frame(&fixtures::hex(&raw)?)?;
        let address = frame.market.context("frame market")?;
        let market = self.markets.get_mut(&address).context("frame market")?;
        self.last = self.last.max(row.ts_recv_ns);
        let connection = row.connection.context("frame connection")?;
        let chain = self
            .chains
            .get_mut(&(connection, frame.sub))
            .context("unsubscribed frame")?;
        match frame.body {
            Body::Book(snapshot) => {
                market.before(frame.epoch, frame.seq, false)?;
                market.book.apply_deltas(&snapshot.deltas(
                    &market.spec,
                    frame.seq,
                    row.ts_recv_ns.into(),
                )?)?;
                market.cut = Some((frame.epoch, frame.seq));
                *chain = Chain::anchored(frame.epoch, frame.seq);
                market.snapshots += 1;
                market.check_book()?;
            }
            Body::Delta(_) | Body::Trades(_) => {
                let step = chain.step(frame.epoch, frame.seq, frame.prev);
                let linked = step == Step::Deliver;
                match step {
                    Step::Duplicate => {
                        self.duplicates += 1;
                        return Ok(());
                    }
                    Step::Gap => {
                        let key = (connection, address, row.channel.clone(), frame.seq);
                        anyhow::ensure!(
                            self.gaps.contains(&key),
                            "unexplained gap {key:?}, prev {:?}",
                            frame.prev
                        );
                        self.observed_gaps.insert(key);
                        *chain = Chain::anchored(frame.epoch, frame.seq);
                    }
                    Step::Deliver => {}
                }
                match frame.body {
                    Body::Delta(updates) => {
                        market.before(frame.epoch, frame.seq, linked)?;
                        anyhow::ensure!(
                            market.cut.is_some(),
                            "delta without bootstrap for {}",
                            market.spec.id
                        );
                        if let Some(batch) = parse::updates(
                            &updates,
                            &market.spec,
                            frame.seq,
                            row.ts_recv_ns.into(),
                        )? {
                            market.book.apply_deltas(&batch)?;
                        }
                        market.cut = Some((frame.epoch, frame.seq));
                        market.deltas += 1;
                        market.check_book()?;
                    }
                    Body::Trades(trades) => {
                        for trade in trades {
                            let tick = trade.tick(&market.spec, row.ts_recv_ns.into())?;
                            anyhow::ensure!(
                                !market.trades.contains_key(&tick.trade_id.to_string()),
                                "duplicate captured trade {}",
                                tick.trade_id
                            );
                            market.trades.insert(tick.trade_id.to_string(), tick);
                        }
                    }
                    _ => anyhow::bail!("expected a replayable frame"),
                }
            }
            Body::Bbo { bid, ask } => {
                parse::quote(bid, ask, &market.spec, row.ts_recv_ns.into())?;
                market.quotes += 1;
            }
            _ => anyhow::bail!("unexpected finalized frame"),
        }
        Ok(())
    }
}

#[test]
#[ignore = "requires KURU_CAPTURE public gzip JSONL archive"]
fn capture_matches_depth_and_trades() -> anyhow::Result<()> {
    let path = std::env::var("KURU_CAPTURE").context("set KURU_CAPTURE")?;
    let path = Path::new(&path);
    let length = path.metadata()?.len();
    let mut replay = Replay::default();
    let complete = rows(path, length, |row| replay.inventory(row))?;
    for market in replay.markets.values_mut() {
        market
            .checkpoints
            .make_contiguous()
            .sort_by_key(|c| (c.epoch, c.seq));
    }
    rows(path, length, |row| replay.frame(row))?;
    let last = replay.last;
    anyhow::ensure!(
        !replay.requested.is_empty(),
        "capture contains no market subscriptions"
    );
    let mut markets = replay.selected_markets();
    markets.sort_by_key(|m| m.spec.id);
    for market in markets {
        if let Some((epoch, _)) = market.cut {
            market.before(epoch, u64::MAX, false)?;
        }
        eprintln!(
            "{} snapshots={} deltas={} trades={} bbo={} checkpoints_matched={} initial_boundary={} unlinked_matched={} unlinked_unverified={} uncovered={}",
            market.spec.id,
            market.snapshots,
            market.deltas,
            market.trades.len(),
            market.quotes,
            market.matched,
            market.boundary,
            market.unlinked_matched,
            market.unlinked_unverified,
            market.checkpoints.len()
        );
        anyhow::ensure!(
            market.matched > 0,
            "no checked checkpoints for {}",
            market.spec.id
        );
        anyhow::ensure!(
            !complete || market.rest_complete,
            "complete gzip lacks complete REST trades for {}",
            market.spec.id
        );
        market.reconcile(last)?;
    }
    anyhow::ensure!(
        replay.gaps == replay.observed_gaps,
        "recorded gap markers did not match sequence failures"
    );
    eprintln!(
        "gzip_complete={complete} bytes={length} resumes={} duplicates={} recorded_gaps={} interruptions={}",
        replay.resumes,
        replay.duplicates,
        replay.gaps.len(),
        replay.interruptions
    );
    Ok(())
}

#[test]
fn captured_resume_bridges_then_links_live_frames() -> anyhow::Result<()> {
    let text = include_str!("../test_data/resume-book.jsonl");
    let mut lines = text.lines();
    let sent: Row = serde_json::from_str(lines.next().context("resume subscription")?)?;
    let request: serde_json::Value = serde_json::from_str(sent.raw.as_deref().context("request")?)?;
    let mut chain = Chain::anchored(
        request["feedEpoch"].as_u64().context("epoch")?,
        request["seq"].as_u64().context("seq")?,
    );
    let mut delivered = 0;
    for line in lines {
        let row: Row = serde_json::from_str(line)?;
        let frame = parse::frame(&fixtures::hex(&row.raw_hex.context("frame")?)?)?;
        assert_eq!(
            chain.step(frame.epoch, frame.seq, frame.prev),
            Step::Deliver
        );
        delivered += 1;
    }
    assert_eq!(delivered, 4);
    Ok(())
}

#[test]
fn dropping_a_captured_resume_frame_is_an_unexplained_gap() -> anyhow::Result<()> {
    let rows = fixtures::binary("resume-book.jsonl")?;
    let mut frames = rows.iter();
    let first = parse::frame(&frames.next().context("first frame")?.1)?;
    let mut chain = Chain::anchored(first.epoch, first.seq);
    frames.next().context("dropped frame")?;
    let after = parse::frame(&frames.next().context("frame after gap")?.1)?;
    assert_eq!(chain.step(after.epoch, after.seq, after.prev), Step::Gap);
    Ok(())
}

#[test]
fn rest_reconciliation_rejects_a_missing_fill_inside_complete_seconds() -> anyhow::Result<()> {
    let spec = fixtures::spec("WETHUSDC")?;
    let (at, raw) = fixtures::text("rest-trades-WETH.jsonl")?;
    let page = parse::rest_trades(raw.as_bytes(), &spec, at)?;
    let mut market = Market::new(spec);
    for (_, tick) in page.trades {
        market.rest.insert(tick.trade_id.to_string(), tick);
    }
    let first = market
        .rest
        .values()
        .map(|t| t.ts_event.as_u64() / 1_000_000_000)
        .min()
        .context("first REST fill")?;
    let last = market
        .rest
        .values()
        .map(|t| t.ts_event.as_u64() / 1_000_000_000)
        .max()
        .context("last REST fill")?;
    market.first = Some(first * 1_000_000_000);
    market.rest_complete = true;
    market.trades.clone_from(&market.rest);
    let mut outside = *market.rest.values().next().context("fill")?;
    outside.ts_event = ((first - 1) * 1_000_000_000).into();
    market
        .trades
        .insert("outside-the-window".to_owned(), outside);
    let end = (last + 1) * 1_000_000_000;
    market.reconcile(end)?;
    let missing = market.rest.keys().next().context("REST fill")?.clone();
    market.trades.remove(&missing);
    assert!(market.reconcile(end).is_err());
    Ok(())
}

#[test]
fn subset_capture_keeps_the_requested_market_even_without_frames() -> anyhow::Result<()> {
    let mut replay = Replay::default();
    for listing in fixtures::markets()?.listings {
        replay
            .markets
            .insert(listing.spec.address, Market::new(listing.spec));
    }
    let spec = fixtures::spec("WETHUSDC")?;
    let row: Row = serde_json::from_value(
        serde_json::json!({"ts_recv_ns":1,"source":"test","connection":1,"channel":"trades@f","sent":true,"raw":serde_json::json!({"op":"sub","id":1,"t":"trades@f","m":spec.address.to_string()}).to_string()}),
    )?;
    replay.subscription(&row)?;
    assert_eq!(replay.requested, BTreeSet::from([spec.address]));
    assert_eq!(
        replay
            .markets
            .get(&spec.address)
            .context("requested")?
            .first,
        Some(1)
    );
    let selected = replay.selected_markets();
    assert_eq!(selected.len(), 1);
    assert_eq!(selected.first().context("selected")?.spec.id, spec.id);
    Ok(())
}

#[test]
fn capture_reconciliation_rejects_altered_trade_economics() -> anyhow::Result<()> {
    let spec = fixtures::spec("WETHUSDC")?;
    let (at, raw) = fixtures::text("rest-trades-WETH.jsonl")?;
    let page = parse::rest_trades(raw.as_bytes(), &spec, at)?;
    let tick = page.trades.first().context("fill")?.1;
    let mut market = Market::new(spec);
    market.first = Some(tick.ts_event.as_u64());
    market.rest_complete = true;
    market.rest.insert(tick.trade_id.to_string(), tick);
    let mut changed = tick;
    changed.aggressor_side = if tick.aggressor_side == nautilus_model::enums::AggressorSide::Buy {
        nautilus_model::enums::AggressorSide::Sell
    } else {
        nautilus_model::enums::AggressorSide::Buy
    };
    market.trades.insert(tick.trade_id.to_string(), changed);
    assert!(
        market
            .reconcile(tick.ts_event.as_u64() + 1_000_000_000)
            .is_err()
    );
    Ok(())
}

#[test]
fn capture_reconciliation_rejects_duplicate_rest_keys() -> anyhow::Result<()> {
    let spec = fixtures::spec("WETHUSDC")?;
    let mut replay = Replay::default();
    replay.markets.insert(spec.address, Market::new(spec));
    let row = || -> anyhow::Result<Row> {
        serde_json::from_str(include_str!("../test_data/rest-trades-WETH.jsonl").trim())
            .map_err(Into::into)
    };
    replay.inventory(row()?)?;
    assert!(replay.inventory(row()?).is_err());
    Ok(())
}
