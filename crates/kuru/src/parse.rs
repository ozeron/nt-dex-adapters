//! Pure Kuru decoders: the REST market catalog, gateway JSON controls, binary `KXMD` frames,
//! REST trades and the gateway REST book. No network or clock access; callers pass the receive
//! time.
//!
//! A binary socket message is an 8-byte big-endian subscription id followed by the `KXMD`
//! payload: magic, wire version 1, kind, view, flags and a u64 feed epoch, then kind-specific
//! fields. Every integer is big-endian. Book snapshots (kind 1) and BBO (kind 5) carry the market
//! address, `marketSeq` and `globalSeq`; deltas (kind 2) and trades (kind 3) also carry
//! `previousMarketSeq` (zero means none) and their source block. Delta tuples are 61 bytes (side,
//! i64 price, u128 total/active/passive size after, u32 order count) and trade tuples 43 bytes
//! (u64 trade id, u16 record index, taker side, i64 price, u128 size, u64 block time in seconds).
//! Snapshot and BBO prices are i128. The layouts follow the decoder in `@toxicflow-labs/ts-sdk`
//! 0.3.1 (`docs/kuru/reference/exchange-ws-decoder.ts`). All three views are decoded; the feed checks the requested view.
//!
//! Mainnet sends finalized compact bootstraps on tentative l2Delta subscriptions. The decoder
//! preserves that view; the feed accepts the exception only in the initial Snapshot phase.
//!
//! Book deltas and quotes carry no venue time, so their `ts_event` is the receive time. Trades
//! use the block timestamp, which has one-second resolution. A delta whose total size is zero
//! deletes the level. A trade is identified by `(tradeId, recordIndex)`, rendered `id-record`.

use std::collections::HashSet;

use anyhow::Context;
use nautilus_core::UnixNanos;
use nautilus_model::{
    data::{BookOrder, OrderBookDelta, OrderBookDeltas, QuoteTick, TradeTick},
    enums::{AggressorSide, BookAction, OrderSide, RecordFlag},
    identifiers::{Symbol, TradeId},
    instruments::{CurrencyPair, InstrumentAny},
    types::{Currency, Money, Quantity, fixed::FIXED_PRECISION},
};
use rust_decimal::Decimal;
use serde::Deserialize;

use crate::common::{Address, MarketSpec, instrument_id, power_of_ten};

#[expect(clippy::as_conversions, reason = "fieldless enum to its u8 repr")]
const F_SNAPSHOT: u8 = RecordFlag::F_SNAPSHOT as u8;
#[expect(clippy::as_conversions, reason = "fieldless enum to its u8 repr")]
const F_LAST: u8 = RecordFlag::F_LAST as u8;
const MAGIC: &[u8; 4] = b"KXMD";
use crate::config::KuruView;
const NANOS_PER_SECOND: u64 = 1_000_000_000;

#[derive(Clone, Debug)]
pub struct Listing {
    pub instrument: InstrumentAny,
    pub spec: MarketSpec,
}

#[derive(Debug, Default)]
pub struct MarketsPage {
    pub listings: Vec<Listing>,
    pub rejected: Vec<String>,
    pub next: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct WireToken<'a> {
    symbol: &'a str,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct WireMarket<'a> {
    market_address: &'a str,
    symbol: &'a str,
    #[serde(borrow)]
    base_token: WireToken<'a>,
    #[serde(borrow)]
    quote_token: WireToken<'a>,
    status: &'a str,
    price_precision: &'a str,
    size_precision: &'a str,
    tick_size: &'a str,
    min_quote_notional_x18: Option<&'a str>,
}

#[derive(Debug, Deserialize)]
struct WirePagination {
    #[serde(rename = "nextCursor")]
    next_cursor: Option<String>,
}

#[derive(Debug, Deserialize)]
struct WireMarkets<'a> {
    #[serde(borrow)]
    data: Vec<WireMarket<'a>>,
    pagination: Option<WirePagination>,
}

fn listing(row: &WireMarket<'_>, received: UnixNanos) -> anyhow::Result<Listing> {
    let id = instrument_id(row.symbol)?;
    let address = Address::parse(row.market_address)?;
    let price_scale = power_of_ten(row.price_precision, 18)?;
    let size_scale = power_of_ten(row.size_precision, u32::from(FIXED_PRECISION))?;
    let tick_raw: u64 = row.tick_size.parse().context("invalid Kuru tick size")?;
    anyhow::ensure!(tick_raw > 0, "zero Kuru tick size for {id}");
    let tick_decimal =
        Decimal::try_from_i128_with_scale(i128::from(tick_raw), price_scale)?.normalize();
    let tick_precision = u8::try_from(tick_decimal.scale())?;
    anyhow::ensure!(
        tick_precision <= FIXED_PRECISION,
        "Kuru tick {tick_decimal} for {id} is finer than {FIXED_PRECISION} decimals"
    );
    let tick = nautilus_model::types::Price::from_decimal_dp(tick_decimal, tick_precision)?;
    let size_precision = u8::try_from(size_scale)?;
    let step = Quantity::from_decimal_dp(Decimal::new(1, size_scale), size_precision)?;
    let quote = Currency::get_or_create_crypto(row.quote_token.symbol);
    let min_notional = row
        .min_quote_notional_x18
        .map(|value| {
            let raw: i128 = value.parse()?;
            anyhow::Ok(Money::from_decimal(
                Decimal::try_from_i128_with_scale(raw, 18)?,
                quote,
            )?)
        })
        .transpose()
        .with_context(|| format!("invalid Kuru minimum notional for {id}"))?;
    let instrument = CurrencyPair::builder()
        .instrument_id(id)
        .raw_symbol(Symbol::new_checked(row.symbol)?)
        .base_currency(Currency::get_or_create_crypto(row.base_token.symbol))
        .quote_currency(quote)
        .price_precision(tick.precision)
        .size_precision(step.precision)
        .price_increment(tick)
        .size_increment(step)
        .maybe_min_notional(min_notional)
        .ts_event(received)
        .ts_init(received)
        .build()
        .with_context(|| format!("invalid Kuru market {id}"))?;
    Ok(Listing {
        instrument: InstrumentAny::CurrencyPair(instrument),
        spec: MarketSpec {
            id,
            address,
            price_scale,
            size_scale,
            tick_raw,
            tick,
            step,
        },
    })
}

pub fn markets(body: &[u8], received: UnixNanos) -> anyhow::Result<MarketsPage> {
    let wire: WireMarkets = serde_json::from_slice(body).context("invalid Kuru market list")?;
    let mut page = MarketsPage {
        next: wire.pagination.and_then(|p| p.next_cursor),
        ..MarketsPage::default()
    };
    let mut symbols = HashSet::new();
    let mut addresses = HashSet::new();
    let mut duplicate = HashSet::new();
    for row in &wire.data {
        if !symbols.insert(row.symbol) {
            duplicate.insert(row.symbol.to_owned());
        }
        if !addresses.insert(row.market_address.to_ascii_lowercase()) {
            duplicate.insert(row.symbol.to_owned());
        }
    }
    for row in &wire.data {
        if row.status != "active" {
            continue;
        }
        if duplicate.contains(row.symbol) {
            page.rejected
                .push(format!("{} is listed more than once", row.symbol));
            continue;
        }
        match listing(row, received) {
            Ok(listing) => page.listings.push(listing),
            Err(error) => page.rejected.push(format!("{}: {error:#}", row.symbol)),
        }
    }
    Ok(page)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Level {
    pub price: i128,
    pub size: u128,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Liquidity {
    pub active: u128,
    pub passive: u128,
    pub orders: u32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Update {
    pub side: OrderSide,
    pub level: Level,
    pub liquidity: Liquidity,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct WireTrade {
    pub id: u64,
    pub record: u16,
    pub taker: AggressorSide,
    pub price: i128,
    pub size: u128,
    pub time_secs: u64,
}

pub(crate) type TradeKey = (u64, u16);

impl WireTrade {
    pub(crate) const fn key(&self) -> TradeKey {
        (self.id, self.record)
    }

    pub(crate) fn tick(&self, spec: &MarketSpec, received: UnixNanos) -> anyhow::Result<TradeTick> {
        anyhow::ensure!(self.time_secs > 0, "zero Kuru trade time");
        let event = self
            .time_secs
            .checked_mul(NANOS_PER_SECOND)
            .context("Kuru trade time out of range")?;
        TradeTick::new_checked(
            spec.id,
            spec.price(self.price)?,
            spec.size(self.size)?,
            self.taker,
            TradeId::new_checked(format!("{}-{}", self.id, self.record))?,
            UnixNanos::from(event),
            received,
        )
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Snapshot {
    pub market: Address,
    pub seq: u64,
    pub bids: Vec<Level>,
    pub asks: Vec<Level>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Body {
    Book(Snapshot),
    Delta(Vec<Update>),
    Trades(Vec<WireTrade>),
    Bbo {
        bid: Option<Level>,
        ask: Option<Level>,
    },
    Lifecycle(Lifecycle),
    Other(u8),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Lifecycle {
    pub action: u8,
    pub block: u64,
    pub block_id: [u8; 32],
    pub parent: Option<[u8; 32]>,
    pub drop_reason: Option<&'static str>,
    pub replacement: Option<[u8; 32]>,
}

fn lifecycle(reader: &mut Reader<'_>) -> anyhow::Result<Lifecycle> {
    let action = reader.u8()?;
    anyhow::ensure!(
        (1..=5).contains(&action),
        "invalid lifecycle action {action}"
    );
    anyhow::ensure!(
        reader.take(3)? == [0; 3],
        "nonzero lifecycle reserved bytes"
    );
    let block = reader.u64()?;
    let block_id = reader.array()?;
    let parent = reader.array::<32>()?;
    let reason = reader.u8()?;
    let present = reader.u8()?;
    anyhow::ensure!(present <= 1, "invalid replacement presence");
    anyhow::ensure!(
        reader.take(2)? == [0; 2],
        "nonzero replacement reserved bytes"
    );
    let replacement = reader.array::<32>()?;
    anyhow::ensure!(
        present == 1 || replacement == [0; 32],
        "nonzero absent replacement"
    );
    let omits_parent = matches!(action, 2 | 3);
    anyhow::ensure!(!omits_parent || parent == [0; 32], "nonzero omitted parent");
    let drop_reason = if action == 5 {
        Some(match reason {
            1 => "competingBlock",
            2 => "sourceDroppedSignal",
            3 => "parentNotCanonical",
            4 => "sourceCorrection",
            _ => anyhow::bail!("invalid drop reason {reason}"),
        })
    } else {
        anyhow::ensure!(
            reason == 0 && present == 0,
            "non-drop event with drop fields"
        );
        None
    };
    Ok(Lifecycle {
        action,
        block,
        block_id,
        parent: (!omits_parent).then_some(parent),
        drop_reason,
        replacement: (present == 1).then_some(replacement),
    })
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Frame {
    pub sub: u64,
    pub view: KuruView,
    pub block: Option<(u64, [u8; 32])>,
    pub details: Vec<Update>,
    pub epoch: u64,
    pub market: Option<Address>,
    pub seq: u64,
    pub prev: Option<u64>,
    pub body: Body,
}

struct Reader<'a> {
    bytes: &'a [u8],
    offset: usize,
}

impl<'a> Reader<'a> {
    fn take(&mut self, len: usize) -> anyhow::Result<&'a [u8]> {
        let end = self
            .offset
            .checked_add(len)
            .filter(|&end| end <= self.bytes.len())
            .with_context(|| format!("Kuru frame truncated at byte {}", self.offset))?;
        let out = self
            .bytes
            .get(self.offset..end)
            .context("Kuru frame truncated")?;
        self.offset = end;
        Ok(out)
    }

    fn array<const N: usize>(&mut self) -> anyhow::Result<[u8; N]> {
        Ok(self.take(N)?.try_into()?)
    }

    fn u8(&mut self) -> anyhow::Result<u8> {
        Ok(self.array::<1>()?[0])
    }

    fn u16(&mut self) -> anyhow::Result<u16> {
        Ok(u16::from_be_bytes(self.array()?))
    }

    fn u32(&mut self) -> anyhow::Result<u32> {
        Ok(u32::from_be_bytes(self.array()?))
    }

    fn u64(&mut self) -> anyhow::Result<u64> {
        Ok(u64::from_be_bytes(self.array()?))
    }

    fn i64(&mut self) -> anyhow::Result<i64> {
        Ok(i64::from_be_bytes(self.array()?))
    }

    fn u128(&mut self) -> anyhow::Result<u128> {
        Ok(u128::from_be_bytes(self.array()?))
    }

    fn i128(&mut self) -> anyhow::Result<i128> {
        Ok(i128::from_be_bytes(self.array()?))
    }

    fn address(&mut self) -> anyhow::Result<Address> {
        Ok(Address(self.array()?))
    }

    fn side(&mut self) -> anyhow::Result<OrderSide> {
        match self.u8()? {
            1 => Ok(OrderSide::Buy),
            2 => Ok(OrderSide::Sell),
            code => anyhow::bail!("unknown Kuru side code {code}"),
        }
    }

    fn count(&mut self, width: usize) -> anyhow::Result<usize> {
        let count = usize::try_from(self.u32()?)?;
        anyhow::ensure!(
            count
                <= self
                    .bytes
                    .len()
                    .saturating_sub(self.offset)
                    .checked_div(width)
                    .unwrap_or_default(),
            "Kuru record count {count} exceeds the frame"
        );
        Ok(count)
    }

    fn finish(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.offset == self.bytes.len(),
            "Kuru frame has {} trailing bytes",
            self.bytes.len().saturating_sub(self.offset)
        );
        Ok(())
    }
}

fn levels(
    reader: &mut Reader<'_>,
    count: usize,
    extended: bool,
    side: OrderSide,
    details: &mut Vec<Update>,
) -> anyhow::Result<Vec<Level>> {
    (0..count)
        .map(|_| {
            let level = Level {
                price: reader.i128()?,
                size: reader.u128()?,
            };
            if extended {
                details.push(Update {
                    side,
                    level,
                    liquidity: Liquidity {
                        active: reader.u128()?,
                        passive: reader.u128()?,
                        orders: reader.u32()?,
                    },
                });
            }
            Ok(level)
        })
        .collect()
}

fn snapshot(reader: &mut Reader<'_>, flags: u8, out: &mut Frame) -> anyhow::Result<Snapshot> {
    anyhow::ensure!(
        matches!(flags, 1 | 2),
        "Kuru L2 book flags must be 1 or 2, got {flags}"
    );
    let market = reader.address()?;
    let seq = reader.u64()?;
    reader.take(8)?;
    out.block = Some((reader.u64()?, reader.array()?));
    reader.take(8 + 4 + 13)?;
    let bids = usize::try_from(reader.u32()?)?;
    let asks = usize::try_from(reader.u32()?)?;
    let width = if flags == 1 { 32 } else { 68 };
    anyhow::ensure!(
        bids.saturating_add(asks)
            <= reader
                .bytes
                .len()
                .saturating_sub(reader.offset)
                .checked_div(width)
                .unwrap_or_default(),
        "Kuru L2 level count exceeds the frame"
    );
    Ok(Snapshot {
        market,
        seq,
        bids: levels(reader, bids, flags == 2, OrderSide::Buy, &mut out.details)?,
        asks: levels(reader, asks, flags == 2, OrderSide::Sell, &mut out.details)?,
    })
}

fn bbo_level(reader: &mut Reader<'_>) -> anyhow::Result<Option<Level>> {
    let present = reader.u8()?;
    let level = Level {
        price: reader.i128()?,
        size: reader.u128()?,
    };
    match present {
        1 => Ok(Some(level)),
        0 => {
            anyhow::ensure!(
                level.price == 0 && level.size == 0,
                "absent Kuru BBO side is not zero-filled"
            );
            Ok(None)
        }
        flag => anyhow::bail!("invalid Kuru BBO presence flag {flag}"),
    }
}

fn decode_updates(reader: &mut Reader<'_>) -> anyhow::Result<Vec<Update>> {
    let count = reader.count(61)?;
    (0..count)
        .map(|_| {
            Ok(Update {
                side: reader.side()?,
                level: Level {
                    price: i128::from(reader.i64()?),
                    size: reader.u128()?,
                },
                liquidity: Liquidity {
                    active: reader.u128()?,
                    passive: reader.u128()?,
                    orders: reader.u32()?,
                },
            })
        })
        .collect()
}

pub(crate) fn frame(bytes: &[u8]) -> anyhow::Result<Frame> {
    let mut reader = Reader { bytes, offset: 0 };
    let sub = reader.u64()?;
    anyhow::ensure!(reader.take(4)? == MAGIC, "missing Kuru KXMD magic");
    let version = reader.u8()?;
    anyhow::ensure!(version == 1, "unsupported Kuru wire version {version}");
    let kind = reader.u8()?;
    let view = KuruView::from_wire(reader.u8()?)?;
    let flags = reader.u8()?;
    let epoch = reader.u64()?;
    let mut out = Frame {
        sub,
        view,
        block: None,
        details: Vec::new(),
        epoch,
        market: None,
        seq: 0,
        prev: None,
        body: Body::Other(kind),
    };
    if !matches!(kind, 1..=5) {
        return Ok(out);
    }
    match kind {
        1 => {
            let book = snapshot(&mut reader, flags, &mut out)?;
            out.market = Some(book.market);
            out.seq = book.seq;
            out.body = Body::Book(book);
        }
        2 | 3 => {
            anyhow::ensure!(flags == 0, "Kuru kind {kind} flags must be 0, got {flags}");
            out.market = Some(reader.address()?);
            out.seq = reader.u64()?;
            out.prev = Some(reader.u64()?).filter(|&prev| prev != 0);
            reader.take(8)?;
            out.block = Some((reader.u64()?, reader.array()?));
            if kind == 2 {
                let updates = decode_updates(&mut reader)?;
                out.body = Body::Delta(updates);
            } else {
                let count = reader.count(43)?;
                let mut trades = Vec::with_capacity(count);
                for _ in 0..count {
                    let id = reader.u64()?;
                    let record = reader.u16()?;
                    let taker = if reader.side()? == OrderSide::Buy {
                        AggressorSide::Buy
                    } else {
                        AggressorSide::Sell
                    };
                    trades.push(WireTrade {
                        id,
                        record,
                        taker,
                        price: i128::from(reader.i64()?),
                        size: reader.u128()?,
                        time_secs: reader.u64()?,
                    });
                }
                out.body = Body::Trades(trades);
            }
        }
        4 => {
            anyhow::ensure!(flags == 0, "invalid lifecycle flags");
            anyhow::ensure!(
                reader.bytes.len().saturating_sub(reader.offset) == 156,
                "expected market lifecycle scope"
            );
            out.market = Some(reader.address()?);
            out.seq = reader.u64()?;
            out.prev = Some(reader.u64()?).filter(|&prev| prev != 0);
            reader.take(8)?;
            let event = lifecycle(&mut reader)?;
            out.block = Some((event.block, event.block_id));
            out.body = Body::Lifecycle(event);
        }
        _ => {
            anyhow::ensure!(flags == 0, "Kuru BBO flags must be 0, got {flags}");
            out.market = Some(reader.address()?);
            out.seq = reader.u64()?;
            reader.take(8 + 8 + 32)?;
            out.body = Body::Bbo {
                bid: bbo_level(&mut reader)?,
                ask: bbo_level(&mut reader)?,
            };
        }
    }
    reader.finish()?;
    Ok(out)
}

impl Snapshot {
    pub(crate) fn deltas(
        &self,
        spec: &MarketSpec,
        sequence: u64,
        received: UnixNanos,
    ) -> anyhow::Result<OrderBookDeltas> {
        anyhow::ensure!(
            self.market == spec.address,
            "Kuru book for {} is not {}",
            self.market,
            spec.id
        );
        let mut deltas = Vec::with_capacity(
            self.bids
                .len()
                .saturating_add(self.asks.len())
                .saturating_add(1),
        );
        let mut clear = OrderBookDelta::clear(spec.id, sequence, received, received);
        clear.flags = F_SNAPSHOT;
        deltas.push(clear);
        let mut best = [None, None];
        for (index, (side, levels)) in [(OrderSide::Buy, &self.bids), (OrderSide::Sell, &self.asks)]
            .into_iter()
            .enumerate()
        {
            let mut previous: Option<i128> = None;
            for level in levels {
                anyhow::ensure!(
                    previous.is_none_or(|old| if side == OrderSide::Buy {
                        level.price < old
                    } else {
                        level.price > old
                    }),
                    "unordered Kuru book for {}",
                    spec.id
                );
                previous = Some(level.price);
                if level.size == 0 {
                    continue;
                }
                if let Some(slot) = best.get_mut(index) {
                    slot.get_or_insert(level.price);
                }
                let order =
                    BookOrder::new(side, spec.price(level.price)?, spec.size(level.size)?, 0);
                deltas.push(OrderBookDelta::new_checked(
                    spec.id,
                    BookAction::Add,
                    order,
                    F_SNAPSHOT,
                    sequence,
                    received,
                    received,
                )?);
            }
        }
        if let [Some(bid), Some(ask)] = best {
            anyhow::ensure!(bid < ask, "crossed Kuru book for {}", spec.id);
        }
        if let Some(last) = deltas.last_mut() {
            last.flags |= F_LAST;
        }
        OrderBookDeltas::new_checked(spec.id, deltas)
    }
}

pub(crate) fn updates(
    updates: &[Update],
    spec: &MarketSpec,
    sequence: u64,
    received: UnixNanos,
) -> anyhow::Result<Option<OrderBookDeltas>> {
    let mut deltas = Vec::with_capacity(updates.len());
    for update in updates {
        let price = spec.price(update.level.price)?;
        let (action, size) = if update.level.size == 0 {
            (BookAction::Delete, Quantity::zero(spec.step.precision))
        } else {
            (BookAction::Update, spec.size(update.level.size)?)
        };
        deltas.push(OrderBookDelta::new_checked(
            spec.id,
            action,
            BookOrder::new(update.side, price, size, 0),
            0,
            sequence,
            received,
            received,
        )?);
    }
    let Some(last) = deltas.last_mut() else {
        return Ok(None);
    };
    last.flags |= F_LAST;
    Ok(Some(OrderBookDeltas::new_checked(spec.id, deltas)?))
}

pub(crate) fn quote(
    bid: Option<Level>,
    ask: Option<Level>,
    spec: &MarketSpec,
    received: UnixNanos,
) -> anyhow::Result<Option<QuoteTick>> {
    let (Some(bid), Some(ask)) = (bid, ask) else {
        return Ok(None);
    };
    anyhow::ensure!(bid.price < ask.price, "crossed Kuru BBO for {}", spec.id);
    Ok(Some(QuoteTick::new_checked(
        spec.id,
        spec.price(bid.price)?,
        spec.price(ask.price)?,
        spec.size(bid.size)?,
        spec.size(ask.size)?,
        received,
        received,
    )?))
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Control {
    Ack {
        id: u64,
        epoch: u64,
    },
    Pong,
    Error {
        id: Option<u64>,
        code: String,
        message: String,
    },
    Resync {
        id: Option<u64>,
        topic: String,
        market: Option<Address>,
    },
    Resub {
        id: u64,
        reason: String,
    },
}

#[derive(Debug, Deserialize)]
struct WireControl<'a> {
    op: &'a str,
    #[serde(rename = "feedEpoch")]
    feed_epoch: Option<u64>,
    id: Option<u64>,
    t: Option<String>,
    m: Option<&'a str>,
    c: Option<String>,
    msg: Option<String>,
    r: Option<String>,
}

pub(crate) fn control(text: &str) -> anyhow::Result<Control> {
    let wire: WireControl = serde_json::from_str(text).context("invalid Kuru control message")?;
    Ok(match wire.op {
        "ack" => Control::Ack {
            id: wire.id.context("Kuru ack without id")?,
            epoch: wire.feed_epoch.context("Kuru ack without feedEpoch")?,
        },
        "pong" => Control::Pong,
        "err" => Control::Error {
            id: wire.id,
            code: wire.c.unwrap_or_default(),
            message: wire.msg.unwrap_or_default(),
        },
        "resync" => Control::Resync {
            id: wire.id,
            topic: wire.t.context("Kuru resync without topic")?,
            market: wire.m.map(Address::parse).transpose()?,
        },
        "resub" => Control::Resub {
            id: wire.id.context("Kuru resub without id")?,
            reason: wire.r.unwrap_or_default(),
        },
        op => anyhow::bail!("unknown Kuru control op {op:?}"),
    })
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct WireRestTrade<'a> {
    trade_id: &'a str,
    record_idx: u16,
    market_address: &'a str,
    is_buy: bool,
    price: &'a str,
    filled_size: &'a str,
    block_timestamp: u64,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct WireRestTrades<'a> {
    feed_epoch: Option<u64>,
    market_seq: Option<&'a str>,
    #[serde(borrow)]
    data: Vec<WireRestTrade<'a>>,
    pagination: Option<WirePagination>,
}

#[derive(Debug, Default)]
pub struct TradesPage {
    pub cursor: Option<(u64, u64)>,
    pub trades: Vec<(TradeKey, TradeTick)>,
    pub next: Option<String>,
}

pub fn rest_trades(
    body: &[u8],
    spec: &MarketSpec,
    _received: UnixNanos,
) -> anyhow::Result<TradesPage> {
    let wire: WireRestTrades = serde_json::from_slice(body).context("invalid Kuru trades")?;
    let cursor = match (wire.feed_epoch, wire.market_seq) {
        (Some(epoch), Some(seq)) => Some((epoch, seq.parse().context("invalid Kuru marketSeq")?)),
        _ => None,
    };
    let mut trades = Vec::with_capacity(wire.data.len());
    for row in wire.data {
        anyhow::ensure!(
            Address::parse(row.market_address)? == spec.address,
            "Kuru trade for {} is not {}",
            row.market_address,
            spec.id
        );
        let trade = WireTrade {
            id: row.trade_id.parse().context("invalid Kuru tradeId")?,
            record: row.record_idx,
            taker: if row.is_buy {
                AggressorSide::Buy
            } else {
                AggressorSide::Sell
            },
            price: row.price.parse().context("invalid Kuru price")?,
            size: row.filled_size.parse().context("invalid Kuru size")?,
            time_secs: row.block_timestamp,
        };
        let event = UnixNanos::from(
            trade
                .time_secs
                .checked_mul(1_000_000_000)
                .context("trade time overflow")?,
        );
        trades.push((trade.key(), trade.tick(spec, event)?));
    }
    Ok(TradesPage {
        cursor,
        trades,
        next: wire.pagination.and_then(|p| p.next_cursor),
    })
}

#[derive(Debug, Deserialize)]
struct WireDepthLevel<'a> {
    price: &'a str,
    total_base: &'a str,
}

#[derive(Debug, Deserialize)]
struct WireDepth<'a> {
    market_id: &'a str,
    market_seq: u64,
    #[serde(borrow)]
    bids: Vec<WireDepthLevel<'a>>,
    #[serde(borrow)]
    asks: Vec<WireDepthLevel<'a>>,
}

#[derive(Debug, Deserialize)]
struct WireDepthEnvelope<'a> {
    #[serde(rename = "feedEpoch")]
    feed_epoch: u64,
    #[serde(borrow)]
    data: WireDepth<'a>,
}

pub(crate) fn rest_depth(body: &[u8]) -> anyhow::Result<(u64, Snapshot)> {
    let wire: WireDepthEnvelope = serde_json::from_slice(body).context("invalid Kuru depth")?;
    let side = |levels: &[WireDepthLevel<'_>]| -> anyhow::Result<Vec<Level>> {
        levels
            .iter()
            .map(|level| {
                Ok(Level {
                    price: level.price.parse()?,
                    size: level.total_base.parse()?,
                })
            })
            .collect()
    };
    Ok((
        wire.feed_epoch,
        Snapshot {
            market: Address::parse(wire.data.market_id)?,
            seq: wire.data.market_seq,
            bids: side(&wire.data.bids)?,
            asks: side(&wire.data.asks)?,
        },
    ))
}

#[cfg(test)]
mod tests {
    use nautilus_model::{data::Data, enums::BookType, orderbook::OrderBook};

    use super::*;
    use crate::fixtures::{self, encode};

    #[test]
    fn lifecycle_round_trip_and_real_mainnet_frame() -> anyhow::Result<()> {
        let spec = fixtures::spec("WETHUSDC")?;
        for action in 1..=5 {
            let bytes = encode::lifecycle(7, 15, &spec, 11, 10, action, KuruView::Proposed);
            let decoded = frame(&bytes)?;
            assert_eq!(decoded.view, KuruView::Proposed);
            assert_eq!((decoded.seq, decoded.prev), (11, Some(10)));
            let Body::Lifecycle(event) = decoded.body else {
                anyhow::bail!("expected lifecycle");
            };
            assert_eq!(event.action, action);
            assert_eq!(event.drop_reason, (action == 5).then_some("competingBlock"));
            assert_eq!(decoded.block, Some((123, [1; 32])));
            for offset in [69, 147] {
                let mut invalid = bytes.clone();
                invalid[offset] = 9;
                assert!(frame(&invalid).is_err());
            }
        }
        let real = fixtures::hex(include_str!("../test_data/lifecycle-WETH.hex").trim())?;
        let decoded = frame(&real)?;
        assert_eq!(decoded.market, Some(spec.address));
        assert_eq!(decoded.view, KuruView::Proposed);
        assert!(matches!(decoded.body, Body::Lifecycle(_)));
        Ok(())
    }

    #[test]
    fn extended_levels_and_delta_keep_liquidity_and_source_block() -> anyhow::Result<()> {
        let spec = fixtures::spec("WETHUSDC")?;
        let snapshot = frame(&encode::extended_snapshot(1, &spec, KuruView::Voted))?;
        assert_eq!(snapshot.details.len(), 1);
        assert_eq!(
            snapshot.details[0].liquidity,
            Liquidity {
                active: 600,
                passive: 400,
                orders: 2
            }
        );
        let delta = frame(&encode::delta(
            1,
            15,
            &spec,
            11,
            10,
            &[(OrderSide::Buy, 14_400_000, 900)],
        ))?;
        assert_eq!(delta.block, Some((0, [0; 32])));
        let Body::Delta(updates) = delta.body else {
            anyhow::bail!("expected delta");
        };
        assert_eq!(
            updates[0].liquidity,
            Liquidity {
                active: 900,
                passive: 0,
                orders: 1
            }
        );
        Ok(())
    }

    #[test]
    fn markets_map_tick_step_and_notional() -> anyhow::Result<()> {
        let page = fixtures::markets()?;
        assert!(page.rejected.is_empty(), "{:?}", page.rejected);
        assert_eq!(page.listings.len(), 10);
        let weth = fixtures::spec("WETHUSDC")?;
        assert_eq!(
            weth.address.to_string(),
            "0x8121ee960066e4344a213f9ac7502395502aee7a"
        );
        assert_eq!(weth.tick.to_string(), "0.01");
        assert_eq!(weth.step.to_string(), "0.0000000001");
        assert_eq!(weth.price(14_381_100)?.to_string(), "1438.11");
        assert!(weth.price(14_381_101).is_err(), "off-tick price");
        assert!(weth.price(0).is_err());
        assert_eq!(weth.size(83_172_763)?.to_string(), "0.0083172763");
        let cbbtc = fixtures::spec("CBBTCUSDC")?;
        assert_eq!(cbbtc.tick.to_string(), "0.1");
        let mon = fixtures::spec("MONUSDC")?;
        assert_eq!(mon.tick.to_string(), "0.000001");
        let InstrumentAny::CurrencyPair(pair) = &page
            .listings
            .iter()
            .find(|row| row.spec.id == weth.id)
            .context("WETH")?
            .instrument
        else {
            anyhow::bail!("expected a currency pair");
        };
        assert_eq!(
            pair.min_notional.map(|m| m.as_decimal()),
            Some(Decimal::TEN)
        );
        Ok(())
    }

    #[test]
    fn duplicate_or_invalid_markets_are_rejected_alone() -> anyhow::Result<()> {
        let body = br#"{"data":[
            {"marketAddress":"0x0000000000000000000000000000000000000001","symbol":"AUSDC","baseToken":{"symbol":"A"},"quoteToken":{"symbol":"USDC"},"status":"active","pricePrecision":"100","sizePrecision":"100","tickSize":"1"},
            {"marketAddress":"0x0000000000000000000000000000000000000002","symbol":"AUSDC","baseToken":{"symbol":"A"},"quoteToken":{"symbol":"USDC"},"status":"active","pricePrecision":"100","sizePrecision":"100","tickSize":"1"},
            {"marketAddress":"0x0000000000000000000000000000000000000003","symbol":"BUSDC","baseToken":{"symbol":"B"},"quoteToken":{"symbol":"USDC"},"status":"active","pricePrecision":"250","sizePrecision":"100","tickSize":"1"},
            {"marketAddress":"0x0000000000000000000000000000000000000004","symbol":"CUSDC","baseToken":{"symbol":"C"},"quoteToken":{"symbol":"USDC"},"status":"paused","pricePrecision":"100","sizePrecision":"100","tickSize":"1"},
            {"marketAddress":"0x0000000000000000000000000000000000000005","symbol":"DUSDC","baseToken":{"symbol":"D"},"quoteToken":{"symbol":"USDC"},"status":"active","pricePrecision":"100","sizePrecision":"100","tickSize":"5"}
        ],"pagination":{"nextCursor":"abc"}}"#;
        let page = markets(body, UnixNanos::from(1))?;
        assert_eq!(
            page.listings
                .iter()
                .map(|row| row.spec.id.symbol.as_str())
                .collect::<Vec<_>>(),
            ["DUSDC"]
        );
        assert_eq!(page.rejected.len(), 3, "{:?}", page.rejected);
        assert_eq!(page.next.as_deref(), Some("abc"));
        let d = &page.listings[0].spec;
        assert_eq!(d.tick.to_string(), "0.05");
        assert_eq!(d.price(105)?.to_string(), "1.05");
        assert!(d.price(103).is_err());
        Ok(())
    }

    #[test]
    fn captured_startup_snapshot_and_deltas_rebuild_an_uncrossed_book() -> anyhow::Result<()> {
        let spec = fixtures::spec("WETHUSDC")?;
        let rows = fixtures::binary("startup-book-WETH.jsonl")?;
        let mut book = OrderBook::new(spec.id, BookType::L2_MBP);
        let mut snapshots = 0;
        let mut applied = 0;
        for (received, bytes) in rows {
            let frame = frame(&bytes)?;
            assert_eq!(frame.market, Some(spec.address));
            match &frame.body {
                Body::Book(snapshot) => {
                    snapshots += 1;
                    let deltas = snapshot.deltas(&spec, frame.seq, received)?;
                    assert_eq!(deltas.deltas[0].action, BookAction::Clear);
                    assert!(deltas.deltas.iter().all(|d| d.flags & F_SNAPSHOT != 0));
                    assert_eq!(deltas.deltas.last().map(|d| d.flags & F_LAST), Some(F_LAST));
                    book.apply_deltas(&deltas)?;
                }
                Body::Delta(list) => {
                    let deltas = updates(list, &spec, frame.seq, received)?.context("empty")?;
                    assert_eq!(deltas.deltas.last().map(|d| d.flags & F_LAST), Some(F_LAST));
                    book.apply_deltas(&deltas)?;
                    applied += 1;
                }
                other => anyhow::bail!("unexpected {other:?}"),
            }
            if let (Some(bid), Some(ask)) = (book.best_bid_price(), book.best_ask_price()) {
                assert!(bid < ask);
            }
        }
        assert_eq!(snapshots, 1);
        assert!(applied > 0);
        Ok(())
    }

    #[test]
    fn captured_trades_keep_ids_aggressor_and_block_time() -> anyhow::Result<()> {
        let rows = fixtures::binary("trades.jsonl")?;
        let specs = fixtures::markets()?;
        let mut seen = 0;
        for (received, bytes) in rows {
            let frame = frame(&bytes)?;
            let spec = specs
                .listings
                .iter()
                .find(|row| Some(row.spec.address) == frame.market)
                .context("market")?
                .spec;
            let Body::Trades(trades) = frame.body else {
                anyhow::bail!("expected trades");
            };
            for trade in trades {
                let tick = trade.tick(&spec, received)?;
                assert_eq!(
                    tick.trade_id.to_string(),
                    format!("{}-{}", trade.id, trade.record)
                );
                assert_eq!(tick.ts_event.as_u64() % NANOS_PER_SECOND, 0);
                assert!(tick.ts_event <= received);
                seen += 1;
            }
        }
        assert!(seen > 0);
        Ok(())
    }

    #[test]
    fn captured_bbo_becomes_a_quote() -> anyhow::Result<()> {
        let spec = fixtures::spec("WETHUSDC")?;
        let (received, bytes) = fixtures::binary("bbo-WETH.jsonl")?
            .into_iter()
            .next()
            .context("fixture")?;
        let frame = frame(&bytes)?;
        let Body::Bbo { bid, ask } = frame.body else {
            anyhow::bail!("expected BBO");
        };
        let tick = quote(bid, ask, &spec, received)?.context("two-sided")?;
        assert!(tick.bid_price < tick.ask_price);
        assert_eq!(quote(bid, None, &spec, received)?, None);
        Ok(())
    }

    #[test]
    fn encoded_frames_round_trip_and_malformed_frames_fail() -> anyhow::Result<()> {
        let spec = fixtures::spec("WETHUSDC")?;
        let bytes = encode::delta(7, 15, &spec, 11, 9, &[(OrderSide::Sell, 14_400_000, 0)]);
        let decoded = frame(&bytes)?;
        assert_eq!(
            (decoded.sub, decoded.epoch, decoded.seq, decoded.prev),
            (7, 15, 11, Some(9))
        );
        let deltas = match &decoded.body {
            Body::Delta(list) => updates(list, &spec, 11, UnixNanos::from(5))?.context("one")?,
            other => anyhow::bail!("unexpected {other:?}"),
        };
        assert_eq!(deltas.deltas[0].action, BookAction::Delete);
        let mut truncated = bytes.clone();
        truncated.pop();
        assert!(frame(&truncated).is_err());
        let mut trailing = bytes.clone();
        trailing.push(0);
        assert!(frame(&trailing).is_err());
        let mut magic = bytes.clone();
        magic[8] = b'X';
        assert!(frame(&magic).is_err());
        let mut proposed = bytes;
        proposed[14] = 1;
        assert_eq!(frame(&proposed)?.view, KuruView::Proposed);
        let first = encode::delta(1, 0, &spec, 2, 0, &[]);
        assert_eq!(frame(&first)?.prev, None);
        Ok(())
    }

    #[test]
    fn crossed_or_unordered_snapshots_are_rejected() -> anyhow::Result<()> {
        let spec = fixtures::spec("WETHUSDC")?;
        let at = UnixNanos::from(1);
        let book = |bids: Vec<i128>, asks: Vec<i128>| Snapshot {
            market: spec.address,
            seq: 1,
            bids: bids
                .into_iter()
                .map(|price| Level { price, size: 10 })
                .collect(),
            asks: asks
                .into_iter()
                .map(|price| Level { price, size: 10 })
                .collect(),
        };
        assert!(
            book(vec![200, 100], vec![300, 400])
                .deltas(&spec, 1, at)
                .is_ok()
        );
        assert!(
            book(vec![100, 200], vec![300])
                .deltas(&spec, 1, at)
                .is_err()
        );
        assert!(book(vec![300], vec![300]).deltas(&spec, 1, at).is_err());
        let mut placeholder = book(vec![200], vec![300]);
        placeholder.asks.insert(
            0,
            Level {
                price: 250,
                size: 0,
            },
        );
        let deltas = placeholder.deltas(&spec, 1, at)?;
        assert_eq!(deltas.deltas.len(), 3, "zero-size levels are skipped");
        Ok(())
    }

    #[test]
    fn controls_decode() -> anyhow::Result<()> {
        assert_eq!(
            control(r#"{"op":"ack","feedEpoch":15,"id":1,"t":"l2Delta@f"}"#)?,
            Control::Ack { id: 1, epoch: 15 }
        );
        assert_eq!(
            control(r#"{"op":"pong","feedEpoch":0,"ts":1}"#)?,
            Control::Pong
        );
        assert!(matches!(
            control(r#"{"op":"err","feedEpoch":15,"id":58,"c":"bad_options","msg":"too many replay subscriptions"}"#)?,
            Control::Error { id: Some(58), ref code, .. } if code == "bad_options"
        ));
        assert_eq!(
            control(
                r#"{"op":"resync","feedEpoch":0,"t":"l2Delta@f","m":"0x8121EE960066e4344A213F9aC7502395502aEe7a","seq":992500}"#
            )?,
            Control::Resync {
                id: None,
                topic: "l2Delta@f".to_owned(),
                market: Some(Address::parse(
                    "0x8121ee960066e4344a213f9ac7502395502aee7a"
                )?),
            }
        );
        assert_eq!(
            control(r#"{"op":"resub","feedEpoch":0,"id":1,"t":"trades@f","r":"publication_gap"}"#)?,
            Control::Resub {
                id: 1,
                reason: "publication_gap".to_owned()
            }
        );
        assert!(control(r#"{"op":"what"}"#).is_err());
        Ok(())
    }

    #[test]
    fn rest_trades_and_depth_decode() -> anyhow::Result<()> {
        let spec = fixtures::spec("WETHUSDC")?;
        let (received, raw) = fixtures::text("rest-trades-WETH.jsonl")?;
        let page = rest_trades(raw.as_bytes(), &spec, received)?;
        assert!(page.cursor.is_some());
        assert_ne!(page.trades.len(), 0);
        let (received, raw) = fixtures::text("rest-depth-WETH.jsonl")?;
        let (epoch, snapshot) = rest_depth(raw.as_bytes())?;
        assert!(epoch > 0 && snapshot.seq > 0);
        let deltas = snapshot.deltas(&spec, snapshot.seq, received)?;
        let mut book = OrderBook::new(spec.id, BookType::L2_MBP);
        book.apply_deltas(&deltas)?;
        assert!(book.best_bid_price() < book.best_ask_price());
        let _ = Data::from(deltas);
        Ok(())
    }
}
