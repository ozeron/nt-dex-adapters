//! Pure `RISEx` decoders: markets, incremental books, trades, oracle prices and funding.
//! Nothing here touches the network or a clock; callers pass the receive time.
//!
//! The book channel has no sequence number. A snapshot is followed by level updates, and each
//! update carries a CRC32 of the venue's full book after it, computed over wei-scaled integers.
//! An update without a checksum, a snapshot whose levels differ from its `level_count`, and a
//! book whose best bid reaches its best ask are rejected. A mirror counts as verified once a
//! checksum matched it.
//! `Mirror` keeps the book, checks every checksum and derives top-of-book quotes, since the
//! venue has no BBO channel. Book sequences are `block_number << 20 | log_index`.
//!
//! The venue trade ID joins two 24-byte order IDs (101 characters), which does not fit a
//! Nautilus `TradeId`. `(block_number, log_index)` is not unique either: one taker sweeping
//! several makers shares a log. The trade ID is `{block}-{log}-{h}`, where `h` is the first 64
//! bits of the SHA-256 of the venue ID in hex, shortened only if the block number grows past 12
//! digits so the ID keeps the 36-character limit; CRC32 collided within one sweep. `VenueTrade`
//! keeps the venue ID and its full digest, so deduplication can detect an ID collision.
//! Trades have no venue timestamp, so `ts_event` is the server's `worker_timestamp`, which the
//! server stamps per connection.
//!
//! `/v1/markets` also carries open interest in base units and `cached_at`, the venue time of
//! the response in seconds. The `system` channel reports maintenance and market warnings.

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    fmt::Write as _,
};

use anyhow::Context;
use nautilus_core::UnixNanos;
use nautilus_model::{
    data::{
        BookOrder, Data, FundingRateUpdate, IndexPriceUpdate, InstrumentStatus, MarkPriceUpdate,
        OrderBookDelta, OrderBookDeltas, QuoteTick, TradeTick,
    },
    enums::{AggressorSide, BookAction, BookType, MarketStatusAction, OrderSide, RecordFlag},
    identifiers::{InstrumentId, Symbol, TradeId},
    instruments::{CryptoPerpetual, InstrumentAny},
    orderbook::OrderBook,
    types::{Currency, Price, Quantity, fixed::FIXED_PRECISION},
};
use nt_dex_support::levels::{price_decimal as price, size_decimal as size};
use rust_decimal::{Decimal, RoundingStrategy};
use serde::Deserialize;
use serde_json::value::RawValue;
use sha2::{Digest as _, Sha256};
use ustr::Ustr;

use crate::common::{decimal, from_wei, instrument_id, to_wei};

const LOG_BITS: u32 = 20;
const TRADE_ID_LEN: usize = 36;
const MINUTE_NS: u64 = 60_000_000_000;

#[derive(Clone, Copy, Debug)]
pub struct MarketSpec {
    pub id: InstrumentId,
    pub market_id: u32,
    pub tick: Price,
    pub lot: Quantity,
    pub funding_minutes: Option<u16>,
    pub min_quantity: Quantity,
}

impl MarketSpec {
    pub fn same_definition(&self, other: &Self) -> bool {
        self.same_grid(other)
            && nt_dex_support::instruments::same_size(self.min_quantity, other.min_quantity)
            && self.funding_minutes == other.funding_minutes
    }

    pub fn same_grid(&self, other: &Self) -> bool {
        self.id == other.id
            && self.market_id == other.market_id
            && nt_dex_support::instruments::same_price(self.tick, other.tick)
            && nt_dex_support::instruments::same_size(self.lot, other.lot)
    }
}

#[derive(Clone, Debug)]
pub struct Listing {
    pub instrument: InstrumentAny,
    pub spec: MarketSpec,
    pub open_interest: Option<Decimal>,
}

#[derive(Clone, Debug)]
pub struct MarketSnapshot {
    pub listings: Vec<Listing>,
    pub ts_event: UnixNanos,
}

#[derive(Deserialize)]
struct MarketConfig<'a> {
    name: &'a str,
    step_size: &'a str,
    step_price: &'a str,
    min_order_size: &'a str,
    unlocked: bool,
}

#[derive(Deserialize)]
#[expect(clippy::struct_field_names, reason = "venue field name")]
struct Market<'a> {
    market_id: &'a str,
    #[serde(borrow)]
    config: MarketConfig<'a>,
    #[serde(default = "active_default")]
    active: bool,
    funding_interval: Option<&'a str>,
    #[serde(borrow, default)]
    open_interest: Option<&'a str>,
}

const fn active_default() -> bool {
    true
}

#[derive(Deserialize)]
struct Markets<'a> {
    #[serde(borrow)]
    markets: Vec<Market<'a>>,
    #[serde(borrow, default)]
    cached_at: Option<&'a str>,
}

#[derive(Deserialize)]
pub(crate) struct Response<T> {
    pub(crate) data: T,
}

pub fn markets(body: &[u8], received: UnixNanos) -> anyhow::Result<Vec<Listing>> {
    Ok(market_snapshot(body, received)?.listings)
}

pub fn market_snapshot(body: &[u8], received: UnixNanos) -> anyhow::Result<MarketSnapshot> {
    let response: Response<Markets<'_>> = serde_json::from_slice(body)?;
    let ts_event = match response.data.cached_at {
        Some(secs) => UnixNanos::from(
            secs.parse::<u64>()?
                .checked_mul(1_000_000_000)
                .context("RISEx cached_at overflow")?,
        ),
        None => received,
    };
    let mut ids = HashSet::new();
    let mut out = Vec::new();
    for row in response.data.markets {
        if !row.active || !row.config.unlocked {
            continue;
        }
        let market_id: u32 = row.market_id.parse()?;
        let (base, quote) = row
            .config
            .name
            .split_once('/')
            .with_context(|| format!("unexpected RISEx market name {:?}", row.config.name))?;
        let id = instrument_id(base)?;
        anyhow::ensure!(ids.insert(id), "two active RISEx markets map to {id}");
        let tick: Price = row.config.step_price.parse().map_err(anyhow::Error::msg)?;
        let lot: Quantity = row.config.step_size.parse().map_err(anyhow::Error::msg)?;
        anyhow::ensure!(
            tick.is_positive() && lot.is_positive(),
            "RISEx {id} has a zero tick or step"
        );
        let min_quantity =
            Quantity::from_decimal_dp(decimal(row.config.min_order_size)?, lot.precision)?;
        let funding_minutes = row
            .funding_interval
            .map(|ns| -> anyhow::Result<u16> {
                let ns: u64 = ns.parse()?;
                anyhow::ensure!(
                    ns.is_multiple_of(MINUTE_NS),
                    "RISEx funding interval {ns} is not whole minutes"
                );
                Ok(u16::try_from(ns / MINUTE_NS)?)
            })
            .transpose()?
            .filter(|minutes| *minutes > 0);
        let quote = Currency::try_from_str(quote)
            .with_context(|| format!("unknown RISEx quote currency {quote}"))?;
        let instrument = CryptoPerpetual::builder()
            .instrument_id(id)
            .raw_symbol(Symbol::new_checked(row.config.name)?)
            .base_currency(Currency::get_or_create_crypto(base))
            .quote_currency(quote)
            .settlement_currency(quote)
            .is_inverse(false)
            .price_precision(tick.precision)
            .size_precision(lot.precision)
            .price_increment(tick)
            .size_increment(lot)
            .min_quantity(min_quantity)
            .ts_event(received)
            .ts_init(received)
            .build()
            .with_context(|| format!("invalid RISEx market {id}"))?;
        out.push(Listing {
            instrument: InstrumentAny::CryptoPerpetual(instrument),
            spec: MarketSpec {
                id,
                market_id,
                tick,
                lot,
                funding_minutes,
                min_quantity,
            },
            open_interest: row.open_interest.map(decimal).transpose()?,
        });
    }
    anyhow::ensure!(!out.is_empty(), "RISEx returned no active markets");
    Ok(MarketSnapshot {
        listings: out,
        ts_event,
    })
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(crate) enum Channel {
    Trades,
    Quotes,
    Book,
    Mark,
    Index,
    Funding,
    Status,
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(crate) enum Wire {
    Orderbook,
    Trades,
    Oracle,
    Funding,
    System,
}

impl Channel {
    pub(crate) const fn wire(self) -> Wire {
        match self {
            Self::Book | Self::Quotes => Wire::Orderbook,
            Self::Trades => Wire::Trades,
            Self::Mark | Self::Index => Wire::Oracle,
            Self::Funding => Wire::Funding,
            Self::Status => Wire::System,
        }
    }
}

impl Wire {
    pub(crate) const ALL: [Self; 5] = [
        Self::Orderbook,
        Self::Trades,
        Self::Oracle,
        Self::Funding,
        Self::System,
    ];

    pub(crate) const fn filtered(self) -> bool {
        !matches!(self, Self::System)
    }

    pub(crate) const fn name(self) -> &'static str {
        match self {
            Self::Orderbook => "orderbook",
            Self::Trades => "trades",
            Self::Oracle => "oracle",
            Self::Funding => "expected_funding_rate",
            Self::System => "system",
        }
    }

    pub(crate) fn from_name(value: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|wire| wire.name() == value)
    }
}

#[derive(Debug, Deserialize)]
pub struct Envelope<'a> {
    #[serde(borrow, default)]
    pub channel: Option<&'a str>,
    #[serde(borrow, default, rename = "type")]
    pub kind: Option<&'a str>,
    #[serde(borrow, default)]
    pub method: Option<&'a str>,
    #[serde(borrow, default)]
    pub status: Option<&'a str>,
    #[serde(borrow, default)]
    pub market_id: Option<&'a str>,
    #[serde(default)]
    pub block_number: Option<u64>,
    #[serde(default)]
    pub log_index: Option<u64>,
    #[serde(borrow, default)]
    pub worker_timestamp: Option<&'a str>,
    #[serde(default)]
    pub checksum: Option<u32>,
    #[serde(default)]
    pub level_count: Option<usize>,
    #[serde(borrow, default)]
    pub data: Option<&'a RawValue>,
}

impl Envelope<'_> {
    pub fn market(&self) -> anyhow::Result<u32> {
        Ok(self.market_id.context("missing RISEx market_id")?.parse()?)
    }

    pub fn ts_event(&self) -> anyhow::Result<UnixNanos> {
        let ns: u64 = self
            .worker_timestamp
            .context("missing RISEx worker_timestamp")?
            .parse()?;
        Ok(UnixNanos::from(ns))
    }

    pub fn sequence(&self) -> anyhow::Result<u64> {
        let block = self.block_number.context("missing RISEx block_number")?;
        let log = self.log_index.context("missing RISEx log_index")?;
        anyhow::ensure!(
            log < 1 << LOG_BITS && block < 1 << (64 - LOG_BITS),
            "RISEx block {block} log {log} exceeds the sequence layout"
        );
        Ok(block << LOG_BITS | log)
    }

    pub(crate) fn payload(&self) -> anyhow::Result<&str> {
        Ok(self.data.context("missing RISEx data")?.get())
    }
}

#[derive(Deserialize)]
struct WireLevel<'a> {
    price: &'a str,
    quantity: &'a str,
}

#[derive(Deserialize)]
struct WireBook<'a> {
    #[serde(borrow, default)]
    bids: Option<Vec<WireLevel<'a>>>,
    #[serde(borrow, default)]
    asks: Option<Vec<WireLevel<'a>>>,
}

#[derive(Debug, Default)]
pub struct BookUpdate {
    pub deltas: Option<OrderBookDeltas>,
    pub quote: Option<QuoteTick>,
}

type Top = (Decimal, Decimal, Decimal, Decimal);

#[derive(Debug, Default)]
pub struct Mirror {
    bids: BTreeMap<Decimal, Decimal>,
    asks: BTreeMap<Decimal, Decimal>,
    top: Option<Top>,
    sequence: u64,
    ts_event: UnixNanos,
    verified: bool,
}

#[expect(clippy::as_conversions, reason = "fieldless enum to its u8 repr")]
const F_SNAPSHOT: u8 = RecordFlag::F_SNAPSHOT as u8;
#[expect(clippy::as_conversions, reason = "fieldless enum to its u8 repr")]
const F_LAST: u8 = RecordFlag::F_LAST as u8;

fn complete(
    spec: MarketSpec,
    frame: &Envelope<'_>,
    book: &WireBook<'_>,
    snapshot: bool,
) -> anyhow::Result<()> {
    if snapshot {
        let levels = book
            .bids
            .as_ref()
            .map_or(0, Vec::len)
            .saturating_add(book.asks.as_ref().map_or(0, Vec::len));
        let advertised = frame
            .level_count
            .context("RISEx book snapshot without level_count")?;
        anyhow::ensure!(
            levels == advertised,
            "RISEx snapshot for {} has {levels} levels but advertises {advertised}",
            spec.id
        );
    } else {
        anyhow::ensure!(
            frame.checksum.is_some(),
            "RISEx book update for {} without a checksum",
            spec.id
        );
    }
    Ok(())
}

impl Mirror {
    pub fn apply(
        &mut self,
        spec: MarketSpec,
        frame: &Envelope<'_>,
        received: UnixNanos,
    ) -> anyhow::Result<BookUpdate> {
        let snapshot = match frame.kind {
            Some("snapshot") => true,
            Some("update") => false,
            other => anyhow::bail!("unexpected RISEx book message {other:?}"),
        };
        let book: WireBook = serde_json::from_str(frame.payload()?)?;
        let sequence = frame.sequence()?;
        let event = frame.ts_event()?;
        let flags = if snapshot { F_SNAPSHOT } else { 0 };
        complete(spec, frame, &book, snapshot)?;
        let mut deltas = Vec::new();
        if snapshot {
            self.bids.clear();
            self.asks.clear();
            self.top = None;
            self.verified = false;
            let mut clear = OrderBookDelta::clear(spec.id, sequence, event, received);
            clear.flags = F_SNAPSHOT;
            deltas.push(clear);
        }
        for (side, levels) in [(OrderSide::Buy, &book.bids), (OrderSide::Sell, &book.asks)] {
            let mut previous: Option<Decimal> = None;
            for level in levels.iter().flatten() {
                let px = decimal(level.price)?;
                let qty = decimal(level.quantity)?;
                anyhow::ensure!(!qty.is_sign_negative(), "negative RISEx size {qty}");
                if snapshot {
                    anyhow::ensure!(!qty.is_zero(), "zero-size level in RISEx snapshot");
                    anyhow::ensure!(
                        previous.is_none_or(|old| if side == OrderSide::Buy {
                            px < old
                        } else {
                            px > old
                        }),
                        "unordered RISEx snapshot for {}",
                        spec.id
                    );
                    previous = Some(px);
                }
                let levels = match side {
                    OrderSide::Buy => &mut self.bids,
                    OrderSide::Sell => &mut self.asks,
                };
                let price = price(px, spec.tick)?;
                let (action, size) = if qty.is_zero() {
                    if levels.remove(&px).is_none() {
                        continue;
                    }
                    (BookAction::Delete, Quantity::zero(spec.lot.precision))
                } else {
                    let size = size(qty, spec.lot)?;
                    match levels.insert(px, qty) {
                        Some(_) => (BookAction::Update, size),
                        None => (BookAction::Add, size),
                    }
                };
                deltas.push(OrderBookDelta::new_checked(
                    spec.id,
                    action,
                    BookOrder::new(side, price, size, 0),
                    flags,
                    sequence,
                    event,
                    received,
                )?);
            }
        }
        if let Some(expected) = frame.checksum {
            let actual = self.checksum()?;
            anyhow::ensure!(
                actual == expected,
                "RISEx book checksum mismatch for {}: local {actual}, venue {expected}",
                spec.id
            );
            self.verified = true;
        }
        if let (Some(bid), Some(ask)) = (self.best_bid(), self.best_ask()) {
            anyhow::ensure!(
                bid < ask,
                "crossed RISEx book for {}: bid {bid}, ask {ask}",
                spec.id
            );
        }
        if let Some(last) = deltas.last_mut() {
            last.flags |= F_LAST;
        }
        self.sequence = sequence;
        self.ts_event = event;
        let deltas = if deltas.is_empty() {
            None
        } else {
            Some(OrderBookDeltas::new_checked(spec.id, deltas)?)
        };
        Ok(BookUpdate {
            deltas,
            quote: self.quote(spec, event, received)?,
        })
    }

    pub fn checksum(&self) -> anyhow::Result<u32> {
        let mut text = String::new();
        let mut bids = self.bids.iter().rev();
        let mut asks = self.asks.iter();
        loop {
            let bid = bids.next();
            let ask = asks.next();
            if bid.is_none() && ask.is_none() {
                break;
            }
            for (px, qty) in bid.into_iter().chain(ask) {
                for value in [px, qty] {
                    if !text.is_empty() {
                        text.push(':');
                    }
                    text.push_str(&to_wei(*value)?.to_string());
                }
            }
        }
        Ok(crc32fast::hash(text.as_bytes()))
    }

    pub fn sequence(&self) -> u64 {
        self.sequence
    }

    pub fn verified(&self) -> bool {
        self.verified
    }

    pub fn snapshot(
        &self,
        spec: MarketSpec,
        received: UnixNanos,
    ) -> anyhow::Result<OrderBookDeltas> {
        let mut clear = OrderBookDelta::clear(spec.id, self.sequence, self.ts_event, received);
        clear.flags = F_SNAPSHOT;
        let mut deltas = vec![clear];
        let sides = [
            (OrderSide::Buy, self.bids.iter().rev().collect::<Vec<_>>()),
            (OrderSide::Sell, self.asks.iter().collect()),
        ];
        for (side, levels) in sides {
            for (px, qty) in levels {
                deltas.push(OrderBookDelta::new_checked(
                    spec.id,
                    BookAction::Add,
                    BookOrder::new(side, price(*px, spec.tick)?, size(*qty, spec.lot)?, 0),
                    F_SNAPSHOT,
                    self.sequence,
                    self.ts_event,
                    received,
                )?);
            }
        }
        if let Some(last) = deltas.last_mut() {
            last.flags |= F_LAST;
        }
        OrderBookDeltas::new_checked(spec.id, deltas)
    }

    pub fn current_quote(
        &self,
        spec: MarketSpec,
        received: UnixNanos,
    ) -> anyhow::Result<Option<QuoteTick>> {
        let Some((bid, bid_size, ask, ask_size)) = self.top else {
            return Ok(None);
        };
        Ok(Some(QuoteTick::new_checked(
            spec.id,
            price(bid, spec.tick)?,
            price(ask, spec.tick)?,
            size(bid_size, spec.lot)?,
            size(ask_size, spec.lot)?,
            self.ts_event,
            received,
        )?))
    }

    pub fn best_bid(&self) -> Option<Decimal> {
        self.bids.keys().next_back().copied()
    }

    pub fn best_ask(&self) -> Option<Decimal> {
        self.asks.keys().next().copied()
    }

    fn quote(
        &mut self,
        spec: MarketSpec,
        event: UnixNanos,
        received: UnixNanos,
    ) -> anyhow::Result<Option<QuoteTick>> {
        let top = match (self.bids.iter().next_back(), self.asks.iter().next()) {
            (Some((bid, bid_size)), Some((ask, ask_size))) => {
                Some((*bid, *bid_size, *ask, *ask_size))
            }
            _ => None,
        };
        if top == self.top {
            return Ok(None);
        }
        self.top = top;
        let Some((bid, bid_size, ask, ask_size)) = top else {
            return Ok(None);
        };
        Ok(Some(QuoteTick::new_checked(
            spec.id,
            price(bid, spec.tick)?,
            price(ask, spec.tick)?,
            size(bid_size, spec.lot)?,
            size(ask_size, spec.lot)?,
            event,
            received,
        )?))
    }
}

pub type Digest = [u8; 32];

pub fn digest(venue_id: &str) -> Digest {
    Sha256::digest(venue_id.as_bytes()).into()
}

fn short_hex(digest: &Digest) -> String {
    digest.iter().take(8).fold(String::new(), |mut hex, byte| {
        let _ = write!(hex, "{byte:02x}");
        hex
    })
}

pub fn trade_id(block: u64, log: u64, venue_id: &str) -> anyhow::Result<TradeId> {
    let prefix = format!("{block}-{log}-");
    let hex = short_hex(&digest(venue_id));
    let width = TRADE_ID_LEN.saturating_sub(prefix.len()).min(hex.len());
    Ok(TradeId::new_checked(format!(
        "{prefix}{}",
        hex.get(..width).context("RISEx trade ID prefix too long")?
    ))?)
}

#[derive(Clone, Debug)]
pub struct VenueTrade {
    pub tick: TradeTick,
    pub block: u64,
    pub log: u64,
    pub venue_id: String,
}

impl VenueTrade {
    fn new(
        spec: MarketSpec,
        venue_id: &str,
        block: u64,
        log: u64,
        fill: (Decimal, Decimal, AggressorSide),
        ts_event: UnixNanos,
        received: UnixNanos,
    ) -> anyhow::Result<Self> {
        let (px, qty, aggressor) = fill;
        Ok(Self {
            tick: TradeTick::new_checked(
                spec.id,
                price(px, spec.tick)?,
                size(qty, spec.lot)?,
                aggressor,
                trade_id(block, log, venue_id)?,
                ts_event,
                received,
            )?,
            block,
            log,
            venue_id: venue_id.to_owned(),
        })
    }

    pub fn digest(&self) -> Digest {
        digest(&self.venue_id)
    }
}

#[derive(Deserialize)]
struct WireTrade<'a> {
    id: &'a str,
    maker_side: u8,
    price: &'a str,
    size: &'a str,
}

pub fn trade(
    spec: MarketSpec,
    frame: &Envelope<'_>,
    received: UnixNanos,
) -> anyhow::Result<VenueTrade> {
    let wire: WireTrade = serde_json::from_str(frame.payload()?)?;
    let aggressor = match wire.maker_side {
        0 => AggressorSide::Sell,
        1 => AggressorSide::Buy,
        other => anyhow::bail!("invalid RISEx maker side {other}"),
    };
    VenueTrade::new(
        spec,
        wire.id,
        frame.block_number.context("missing RISEx block_number")?,
        frame.log_index.context("missing RISEx log_index")?,
        (decimal(wire.price)?, decimal(wire.size)?, aggressor),
        frame.ts_event()?,
        received,
    )
}

#[derive(Deserialize)]
struct WireOraclePrice<'a> {
    #[serde(borrow, default)]
    index_price: Option<&'a str>,
    #[serde(borrow, default)]
    mark_price: Option<&'a str>,
}

#[derive(Deserialize)]
struct WireOracle<'a> {
    #[serde(borrow)]
    prices: HashMap<&'a str, WireOraclePrice<'a>>,
}

fn reference_price(wei: &str) -> anyhow::Result<Price> {
    let value = from_wei(wei)?.round_dp_with_strategy(
        u32::from(FIXED_PRECISION),
        RoundingStrategy::MidpointNearestEven,
    );
    anyhow::ensure!(
        value > Decimal::ZERO,
        "non-positive RISEx oracle price {wei}"
    );
    Ok(Price::from_decimal_dp(value, FIXED_PRECISION)?)
}

pub fn oracle<S: std::hash::BuildHasher>(
    specs: &HashMap<u32, MarketSpec, S>,
    frame: &Envelope<'_>,
    received: UnixNanos,
) -> anyhow::Result<Vec<Data>> {
    let wire: WireOracle = serde_json::from_str(frame.payload()?)?;
    let event = frame.ts_event()?;
    let mut out = Vec::new();
    let mut markets: Vec<_> = wire.prices.iter().collect();
    markets.sort_by_key(|(market, _)| market.parse::<u32>().unwrap_or(u32::MAX));
    for (market, prices) in markets {
        let Some(spec) = specs.get(&market.parse()?) else {
            continue;
        };
        if let Some(mark) = prices.mark_price {
            out.push(Data::MarkPrice(MarkPriceUpdate::new(
                spec.id,
                reference_price(mark)?,
                event,
                received,
            )));
        }
        if let Some(index) = prices.index_price {
            out.push(Data::IndexPrice(IndexPriceUpdate::new(
                spec.id,
                reference_price(index)?,
                event,
                received,
            )));
        }
    }
    Ok(out)
}

#[derive(Deserialize)]
struct WireFunding<'a> {
    market_id: &'a str,
    next_funding_time: &'a str,
    estimated_rate: &'a str,
}

pub fn funding<S: std::hash::BuildHasher>(
    specs: &HashMap<u32, MarketSpec, S>,
    frame: &Envelope<'_>,
    received: UnixNanos,
) -> anyhow::Result<Vec<FundingRateUpdate>> {
    let rows: Vec<WireFunding> = serde_json::from_str(frame.payload()?)?;
    let event = frame.ts_event()?;
    let mut out = Vec::new();
    for row in rows {
        let Some(spec) = specs.get(&row.market_id.parse()?) else {
            continue;
        };
        let next: u64 = row.next_funding_time.parse()?;
        out.push(FundingRateUpdate::new(
            spec.id,
            decimal(row.estimated_rate)?,
            spec.funding_minutes,
            Some(UnixNanos::from(next)),
            event,
            received,
        ));
    }
    Ok(out)
}

#[derive(Deserialize)]
struct WireWarning {
    market_id: u32,
    message: String,
    starts_at: u64,
    ends_at: u64,
}

#[derive(Deserialize)]
struct WireSystem {
    is_maintenance_mode: bool,
    #[serde(default)]
    message: String,
    #[serde(default)]
    maintenance_phase: String,
    #[serde(default)]
    market_warnings: Vec<WireWarning>,
}

pub fn system<S: std::hash::BuildHasher>(
    specs: &HashMap<u32, MarketSpec, S>,
    frame: &Envelope<'_>,
    received: UnixNanos,
) -> anyhow::Result<Vec<InstrumentStatus>> {
    let wire: WireSystem = serde_json::from_str(frame.payload()?)?;
    let event = frame.ts_event()?;
    let now_secs = event.as_u64() / 1_000_000_000;
    let halted = wire.is_maintenance_mode || wire.maintenance_phase == "active";
    let phase = (!wire.maintenance_phase.is_empty()).then(|| Ustr::from(&wire.maintenance_phase));
    let general = (!wire.message.is_empty()).then(|| Ustr::from(&wire.message));
    let warnings: HashMap<u32, Ustr> = wire
        .market_warnings
        .iter()
        .filter(|w| (w.starts_at..=w.ends_at).contains(&now_secs))
        .map(|w| (w.market_id, Ustr::from(&w.message)))
        .collect();
    let mut markets: Vec<_> = specs.values().collect();
    markets.sort_by_key(|spec| spec.market_id);
    Ok(markets
        .into_iter()
        .map(|spec| {
            InstrumentStatus::new(
                spec.id,
                if halted {
                    MarketStatusAction::Pause
                } else {
                    MarketStatusAction::Trading
                },
                event,
                received,
                warnings.get(&spec.market_id).copied().or(general),
                phase,
                Some(!halted),
                Some(!halted),
                None,
            )
        })
        .collect())
}

#[derive(Deserialize)]
struct RestBook<'a> {
    #[serde(borrow, default)]
    bids: Option<Vec<WireLevel<'a>>>,
    #[serde(borrow, default)]
    asks: Option<Vec<WireLevel<'a>>>,
    #[serde(default)]
    total_bids: Option<&'a str>,
    #[serde(default)]
    total_asks: Option<&'a str>,
}

pub fn rest_book(
    body: &[u8],
    spec: MarketSpec,
    depth: Option<usize>,
    received: UnixNanos,
) -> anyhow::Result<OrderBook> {
    let response: Response<RestBook<'_>> = serde_json::from_slice(body)?;
    let mut book = OrderBook::new(spec.id, BookType::L2_MBP);
    for (side, levels, total) in [
        (
            OrderSide::Buy,
            &response.data.bids,
            response.data.total_bids,
        ),
        (
            OrderSide::Sell,
            &response.data.asks,
            response.data.total_asks,
        ),
    ] {
        let returned = levels.as_ref().map_or(0, Vec::len);
        if depth.is_none()
            && let Some(total) = total
        {
            let total: usize = total.parse()?;
            anyhow::ensure!(
                returned >= total,
                "RISEx returned {returned} of {total} {side} levels for {}",
                spec.id
            );
        }
        for level in levels.iter().flatten().take(depth.unwrap_or(usize::MAX)) {
            let qty = decimal(level.quantity)?;
            if qty.is_zero() {
                continue;
            }
            let order = BookOrder::new(
                side,
                price(decimal(level.price)?, spec.tick)?,
                size(qty, spec.lot)?,
                0,
            );
            book.add(order, 0, 0, received);
        }
    }
    Ok(book)
}

#[derive(Deserialize)]
struct RestTrade<'a> {
    id: &'a str,
    maker_side: &'a str,
    price: &'a str,
    size: &'a str,
    time: &'a str,
    block_number: &'a str,
    log_index: &'a str,
}

#[derive(Deserialize)]
struct RestTrades<'a> {
    #[serde(borrow, default)]
    trades: Option<Vec<RestTrade<'a>>>,
}

pub fn rest_trades(
    body: &[u8],
    spec: MarketSpec,
    received: UnixNanos,
) -> anyhow::Result<Vec<VenueTrade>> {
    let response: Response<RestTrades<'_>> = serde_json::from_slice(body)?;
    response
        .data
        .trades
        .unwrap_or_default()
        .into_iter()
        .map(|row| {
            let aggressor = match row.maker_side {
                "BUY" => AggressorSide::Sell,
                "SELL" => AggressorSide::Buy,
                other => anyhow::bail!("invalid RISEx maker side {other}"),
            };
            let time: u64 = row.time.parse()?;
            VenueTrade::new(
                spec,
                row.id,
                row.block_number.parse()?,
                row.log_index.parse()?,
                (decimal(row.price)?, decimal(row.size)?, aggressor),
                UnixNanos::from(time),
                received,
            )
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Deserialize)]
    struct Capture {
        ts_recv_ns: u64,
        raw: String,
    }

    fn rows(text: &str) -> anyhow::Result<Vec<Capture>> {
        text.lines()
            .map(|line| Ok(serde_json::from_str(line)?))
            .collect()
    }

    fn specs() -> anyhow::Result<HashMap<u32, MarketSpec>> {
        let row: Capture = serde_json::from_str(include_str!("../test_data/markets.jsonl"))?;
        Ok(markets(row.raw.as_bytes(), row.ts_recv_ns.into())?
            .into_iter()
            .map(|listing| (listing.spec.market_id, listing.spec))
            .collect())
    }

    #[test]
    fn captured_markets_skip_inactive_duplicates() -> anyhow::Result<()> {
        let row: Capture = serde_json::from_str(include_str!("../test_data/markets.jsonl"))?;
        let listings = markets(row.raw.as_bytes(), row.ts_recv_ns.into())?;
        let btc = listings
            .iter()
            .find(|listing| listing.spec.market_id == 1)
            .context("missing BTC")?;
        let InstrumentAny::CryptoPerpetual(def) = &btc.instrument else {
            anyhow::bail!("unexpected instrument type");
        };
        assert_eq!(def.id.to_string(), "BTC-PERP.RISEX");
        assert_eq!(def.raw_symbol.as_str(), "BTC/USDC");
        assert_eq!(def.price_increment.to_string(), "0.1");
        assert_eq!(def.size_increment.to_string(), "0.000001");
        assert_eq!(
            def.min_quantity.map(|q| q.to_string()).as_deref(),
            Some("0.000150")
        );
        assert_eq!(def.settlement_currency.code.as_str(), "USDC");
        assert_eq!(btc.spec.funding_minutes, Some(60));
        let doge: Vec<_> = listings
            .iter()
            .filter(|listing| listing.spec.id.symbol.as_str() == "DOGE-PERP")
            .collect();
        assert_eq!(doge.len(), 1);
        assert_eq!(doge.first().map(|l| l.spec.market_id), Some(14));
        let sndk: Vec<_> = listings
            .iter()
            .filter(|listing| listing.spec.id.symbol.as_str() == "SNDK-PERP")
            .map(|listing| listing.spec.market_id)
            .collect();
        assert_eq!(sndk, vec![58]);
        Ok(())
    }

    fn replay_book(fixture: &str) -> anyhow::Result<(Mirror, usize, usize)> {
        let specs = specs()?;
        let mut mirror = Mirror::default();
        let mut checked = 0_usize;
        let mut quotes = 0_usize;
        for (i, row) in rows(fixture)?.iter().enumerate() {
            let frame: Envelope = serde_json::from_str(&row.raw)?;
            let spec = *specs.get(&frame.market()?).context("unknown market")?;
            let update = mirror.apply(spec, &frame, row.ts_recv_ns.into())?;
            let deltas = update.deltas.context("empty book frame")?;
            if i == 0 {
                let first = deltas.deltas.first().context("empty snapshot")?;
                assert_eq!(first.action, BookAction::Clear);
                assert!(deltas.deltas.iter().all(|d| d.flags & F_SNAPSHOT != 0));
            }
            assert_eq!(deltas.sequence, frame.sequence()?);
            assert_eq!(deltas.ts_init, UnixNanos::from(row.ts_recv_ns));
            assert!(deltas.deltas.last().is_some_and(|d| d.flags & F_LAST != 0));
            checked = checked.saturating_add(usize::from(frame.checksum.is_some()));
            quotes = quotes.saturating_add(usize::from(update.quote.is_some()));
        }
        Ok((mirror, checked, quotes))
    }

    #[test]
    fn captured_books_match_every_venue_checksum() -> anyhow::Result<()> {
        for fixture in [
            include_str!("../test_data/startup-orderbook.jsonl"),
            include_str!("../test_data/reconnect-orderbook.jsonl"),
        ] {
            let (mirror, checked, quotes) = replay_book(fixture)?;
            assert_eq!(checked, 39);
            assert!(quotes > 0);
            assert!(mirror.best_bid() < mirror.best_ask());
        }
        Ok(())
    }

    #[test]
    fn dropped_update_is_detected_by_checksum() -> anyhow::Result<()> {
        let specs = specs()?;
        let mut mirror = Mirror::default();
        let frames = rows(include_str!("../test_data/startup-orderbook.jsonl"))?;
        let mut failed = false;
        for (i, row) in frames.iter().enumerate() {
            if i == 1 {
                continue;
            }
            let frame: Envelope = serde_json::from_str(&row.raw)?;
            let spec = *specs.get(&frame.market()?).context("unknown market")?;
            if mirror.apply(spec, &frame, row.ts_recv_ns.into()).is_err() {
                failed = true;
                break;
            }
        }
        assert!(failed, "a missing update must break the checksum");
        Ok(())
    }

    #[test]
    fn captured_trades_take_the_opposite_of_the_maker() -> anyhow::Result<()> {
        let specs = specs()?;
        let mut ids = HashSet::new();
        for row in rows(include_str!("../test_data/trades.jsonl"))? {
            let frame: Envelope = serde_json::from_str(&row.raw)?;
            let spec = *specs.get(&frame.market()?).context("unknown market")?;
            let tick = trade(spec, &frame, row.ts_recv_ns.into())?.tick;
            let raw: serde_json::Value = serde_json::from_str(&row.raw)?;
            let maker = raw
                .pointer("/data/maker_side")
                .and_then(serde_json::Value::as_u64);
            let expected = if maker == Some(0) {
                AggressorSide::Sell
            } else {
                AggressorSide::Buy
            };
            assert_eq!(tick.aggressor_side, expected);
            assert_eq!(tick.ts_event, frame.ts_event()?);
            assert_eq!(tick.ts_init, UnixNanos::from(row.ts_recv_ns));
            assert!(tick.trade_id.as_str().len() <= 36);
            assert!(ids.insert(tick.trade_id));
        }
        assert!(!ids.is_empty());
        Ok(())
    }

    #[test]
    fn trade_ids_fit_and_separate_one_sweep() -> anyhow::Result<()> {
        let maker = |n: u32| {
            format!(
                "0x00000000000106810000000001b13382{n:016x}-0x00000000000000da0000000001b133b10000000000000274"
            )
        };
        let ids: HashSet<_> = (0..10_000)
            .map(|n| trade_id(28_372_767, 91, &maker(n)))
            .collect::<anyhow::Result<_>>()?;
        assert_eq!(ids.len(), 10_000);
        let first = "0x00000004000034753b0505ef0788e7db0000000000000075-0x00000000000000da3528759765b366a600000000000001aa";
        let second = "0x0000000400003475c5e757f8dfc6c55b0000000000000075-0x00000000000000da37b22af078031bf900000000000001aa";
        assert_eq!(
            crc32fast::hash(first.as_bytes()),
            crc32fast::hash(second.as_bytes())
        );
        assert_ne!(trade_id(5, 7, first)?, trade_id(5, 7, second)?);
        let widest = trade_id((1 << 44) - 1, (1 << 20) - 1, &maker(0))?;
        assert!(widest.as_str().len() <= 36);
        assert!(
            trade_id(28_372_767, 91, &maker(0))?
                .as_str()
                .ends_with(&short_hex(&digest(&maker(0))))
        );
        Ok(())
    }

    #[test]
    fn book_frames_must_be_complete_checked_and_uncrossed() -> anyhow::Result<()> {
        let spec = *specs()?.get(&1).context("missing BTC")?;
        let snapshot = |count: usize| {
            serde_json::json!({"channel":"orderbook","type":"snapshot","market_id":"1",
                "data":{"bids":[{"price":"100","quantity":"1"}],"asks":[{"price":"101","quantity":"2"}]},
                "level_count":count,"block_number":10,"log_index":0,"worker_timestamp":"1"})
            .to_string()
        };
        let update = |bid: &str, checksum: Option<u32>| {
            let mut frame = serde_json::json!({"channel":"orderbook","type":"update","market_id":"1",
                "data":{"bids":[{"price":bid,"quantity":"1"}],"asks":[]},
                "block_number":11,"log_index":0,"worker_timestamp":"2"});
            if let Some(checksum) = checksum {
                frame["checksum"] = checksum.into();
            }
            frame.to_string()
        };
        let apply = |mirror: &mut Mirror, text: &str| -> anyhow::Result<BookUpdate> {
            let frame: Envelope = serde_json::from_str(text)?;
            mirror.apply(spec, &frame, UnixNanos::default())
        };
        let expected = |bid: &str| -> anyhow::Result<u32> {
            let mut scratch = Mirror::default();
            scratch.bids.insert(decimal("100")?, decimal("1")?);
            scratch.bids.insert(decimal(bid)?, decimal("1")?);
            scratch.asks.insert(decimal("101")?, decimal("2")?);
            scratch.checksum()
        };
        let ready = || -> anyhow::Result<Mirror> {
            let mut mirror = Mirror::default();
            apply(&mut mirror, &snapshot(2))?;
            Ok(mirror)
        };

        let error = apply(&mut Mirror::default(), &snapshot(3))
            .err()
            .context("short snapshot")?;
        assert!(error.to_string().contains("advertises 3"), "{error}");
        let mut mirror = ready()?;
        assert!(!mirror.verified());
        let error = apply(&mut mirror, &update("100.5", None))
            .err()
            .context("unchecked update")?;
        assert!(error.to_string().contains("without a checksum"), "{error}");
        let mut mirror = ready()?;
        let error = apply(&mut mirror, &update("101.5", Some(expected("101.5")?)))
            .err()
            .context("crossed update")?;
        assert!(error.to_string().contains("crossed"), "{error}");
        let mut mirror = ready()?;
        apply(&mut mirror, &update("100.5", Some(expected("100.5")?)))?;
        assert!(mirror.verified());
        Ok(())
    }

    #[test]
    fn rest_history_ids_match_stream_ids() -> anyhow::Result<()> {
        let specs = specs()?;
        let row: Capture = serde_json::from_str(include_str!("../test_data/rest-trades.jsonl"))?;
        let spec = *specs.get(&2).context("missing ETH")?;
        let history = rest_trades(row.raw.as_bytes(), spec, row.ts_recv_ns.into())?;
        assert_ne!(history.len(), 0);
        let unique: HashSet<_> = history.iter().map(|t| t.tick.trade_id).collect();
        assert_eq!(unique.len(), history.len());
        let raw: serde_json::Value = serde_json::from_str(&row.raw)?;
        let first = raw.pointer("/data/trades/0").context("missing trade")?;
        let field = |name: &str| {
            first
                .get(name)
                .and_then(serde_json::Value::as_str)
                .context("missing field")
        };
        let id = trade_id(
            field("block_number")?.parse()?,
            field("log_index")?.parse()?,
            field("id")?,
        )?;
        assert_eq!(history.first().map(|t| t.tick.trade_id), Some(id));
        Ok(())
    }

    #[test]
    fn oracle_wei_becomes_fixed_precision_prices() -> anyhow::Result<()> {
        let specs = specs()?;
        for row in rows(include_str!("../test_data/oracle.jsonl"))? {
            let frame: Envelope = serde_json::from_str(&row.raw)?;
            let data = oracle(&specs, &frame, row.ts_recv_ns.into())?;
            assert_eq!(data.len(), 4);
            for item in &data {
                let (value, ts_event, ts_init) = match item {
                    Data::MarkPrice(m) => (m.value, m.ts_event, m.ts_init),
                    Data::IndexPrice(i) => (i.value, i.ts_event, i.ts_init),
                    _ => anyhow::bail!("unexpected oracle output"),
                };
                assert_eq!(value.precision, FIXED_PRECISION);
                assert!(value.as_decimal() > Decimal::ONE_HUNDRED);
                assert_eq!(
                    (ts_event, ts_init),
                    (frame.ts_event()?, row.ts_recv_ns.into())
                );
            }
        }
        Ok(())
    }

    #[test]
    fn expected_funding_keeps_next_settlement() -> anyhow::Result<()> {
        let specs = specs()?;
        for row in rows(include_str!("../test_data/expected-funding.jsonl"))? {
            let frame: Envelope = serde_json::from_str(&row.raw)?;
            let rates = funding(&specs, &frame, row.ts_recv_ns.into())?;
            assert_eq!(rates.len(), 2);
            for rate in rates {
                assert_eq!(rate.interval, Some(60));
                let next = rate.next_funding_ns.context("missing next funding")?;
                assert_eq!(next.as_u64() % 3_600_000_000_000, 0);
                assert!(rate.rate.abs() < Decimal::ONE);
            }
        }
        Ok(())
    }

    #[test]
    fn cut_rest_book_serves_a_depth_but_not_a_full_book() -> anyhow::Result<()> {
        let specs = specs()?;
        let btc = specs.get(&1).copied().context("missing BTC")?;
        let row: Capture = serde_json::from_str(include_str!("../test_data/rest-book.jsonl"))?;
        let book = rest_book(row.raw.as_bytes(), btc, Some(2), row.ts_recv_ns.into())?;
        assert_eq!(book.bids(None).count(), 2);
        assert_eq!(book.asks(None).count(), 2);
        assert_eq!(
            book.best_bid_price().map(|p| p.to_string()).as_deref(),
            Some("59457.4")
        );
        let full = rest_book(row.raw.as_bytes(), btc, None, row.ts_recv_ns.into());
        assert!(full.is_err_and(|e| e.to_string().contains("3 of 209")));
        Ok(())
    }

    #[test]
    fn system_snapshot_trades_every_market_and_ignores_expired_warnings() -> anyhow::Result<()> {
        let specs = specs()?;
        let row: Capture = serde_json::from_str(
            include_str!("../test_data/system.jsonl")
                .lines()
                .next()
                .context("empty fixture")?,
        )?;
        let frame: Envelope = serde_json::from_str(&row.raw)?;
        let statuses = system(&specs, &frame, row.ts_recv_ns.into())?;
        assert_eq!(statuses.len(), specs.len());
        for status in &statuses {
            assert_eq!(status.action, MarketStatusAction::Trading);
            assert_eq!(status.is_trading, Some(true));
            assert_eq!(status.reason, None);
            assert_eq!(
                status.trading_event.map(|e| e.to_string()).as_deref(),
                Some("none")
            );
            assert_eq!(status.ts_event, frame.ts_event()?);
        }
        Ok(())
    }

    #[test]
    fn rejected_subscription_reports_error_status() -> anyhow::Result<()> {
        let row: Capture =
            serde_json::from_str(include_str!("../test_data/subscribe-ticker-rejected.jsonl"))?;
        let frame: Envelope = serde_json::from_str(&row.raw)?;
        assert_eq!(frame.kind, Some("subscribed"));
        assert_eq!(frame.status, Some("error"));
        assert_eq!(frame.channel.and_then(Wire::from_name), None);
        for row in rows(include_str!("../test_data/startup-subscribed.jsonl"))? {
            let frame: Envelope = serde_json::from_str(&row.raw)?;
            assert_eq!(frame.status, Some("success"));
            assert!(frame.channel.and_then(Wire::from_name).is_some());
        }
        Ok(())
    }
}
