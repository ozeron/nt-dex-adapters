//! Pure `TxFlow` decoders: `perpMeta` definitions, `l2BookDepth` snapshots and deltas, `bbo`
//! quotes, node trades, `allAssetCtxs` reference prices and funding, REST books and candles.
//! Nothing here touches the network or a clock; callers pass the local receive time.
//!
//! - `/info` replies are wrapped in `{"success":true,"code":0,"data":…}`; `info_data` unwraps it.
//! - `basePrecision` is `10^-szDecimals`; a negative `szDecimals` (DOGE, PEPE) steps sizes in tens.
//! - An `l2BookDepth` snapshot becomes Clear plus Adds; a delta becomes Update (`sz > 0`) or Delete
//!   (`sz == 0`), and a delta that changed no level yields `None`. `seq` is contiguous per
//!   instrument within one connection only. Busy deltas can lead the asks with a
//!   `{"px":"0.0","sz":"0","n":0}` placeholder; it changes no level and is skipped.
//! - `bbo` is `[bestBid, bestAsk]`; a null side yields no quote.
//! - Node trade IDs share a counter across instruments. REST can assign the same fill a different ID.
//! - `allAssetCtxs` carries every market's context at one block about every three seconds.
//!   `activeAssetCtx` is not used because the node serves only the last coin subscribed per socket.
//!   `blockTime` stamps the event; without it the receive time is used.
//! - Funding is published in percent per hourly settlement, so `0.00125` becomes `0.0000125`.
//!   Mark and oracle prices keep their exact decimals at `FIXED_PRECISION`.
//! - `candles` reads `candleSnapshot` trade counts and base volume as the venue's own statistic.
//!   `bars` turns the same rows into LAST EXTERNAL bars stamped at the interval close; the row
//!   still forming has a close after the reply time and is dropped. Quiet intervals arrive as
//!   flat rows with zero volume and are kept.
//! - `rest_trades` stamps `ts_init` at the fill time, because Nautilus trims a `TradesResponse`
//!   to the requested range by `ts_init`.
//! - `statuses` maps `perpMeta` with delisted rows: `delisted` is not available for trading,
//!   `haltTrading` is a halt, anything else is trading.
use std::collections::{HashMap, HashSet};

use anyhow::Context;
use nautilus_core::UnixNanos;
use nautilus_model::{
    data::{
        Bar, BarType, BookOrder, FundingRateUpdate, IndexPriceUpdate, MarkPriceUpdate,
        OrderBookDelta, OrderBookDeltas, QuoteTick, TradeTick,
    },
    enums::{
        AggregationSource, AggressorSide, BarAggregation, BookAction, BookType, MarketStatusAction,
        OrderSide, PriceType, RecordFlag,
    },
    identifiers::{InstrumentId, Symbol, TradeId},
    instruments::{CryptoPerpetual, InstrumentAny},
    orderbook::OrderBook,
    types::{Currency, Price, Quantity, fixed::FIXED_PRECISION},
};
use rust_decimal::Decimal;
use serde::Deserialize;

use crate::common::{instrument_id, millis, price, size, volume};

pub const FUNDING_INTERVAL_MINS: u16 = 60;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TickSpec {
    pub id: InstrumentId,
    pub index: u64,
    pub tick: Price,
    pub lot: Quantity,
}

#[derive(Deserialize)]
struct Envelope<T> {
    success: bool,
    code: i64,
    message: Option<String>,
    data: Option<T>,
}

pub fn info_data<'a, T: Deserialize<'a>>(body: &'a [u8]) -> anyhow::Result<T> {
    let envelope: Envelope<T> = serde_json::from_slice(body).context("invalid TxFlow /info")?;
    anyhow::ensure!(
        envelope.success && envelope.code == 0,
        "TxFlow /info error {}: {}",
        envelope.code,
        envelope.message.unwrap_or_default()
    );
    envelope.data.context("TxFlow /info reply without data")
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PerpRow {
    name: String,
    base_currency: String,
    quote_currency: String,
    currency_type: String,
    base_precision: String,
    sz_decimals: i32,
    index: u64,
    price_tick: String,
    price_precision: String,
    max_limit_order_size: Option<u64>,
    #[serde(default)]
    delisted: bool,
    #[serde(default)]
    halt_trading: bool,
}

#[derive(Debug, Deserialize)]
struct PerpMeta {
    universe: Vec<PerpRow>,
}

pub fn instruments(
    body: &[u8],
    received: UnixNanos,
) -> anyhow::Result<(Vec<InstrumentAny>, Vec<TickSpec>)> {
    let meta: PerpMeta = info_data(body)?;
    let mut indexes = HashSet::new();
    let mut ids = HashSet::new();
    let mut out = Vec::new();
    let mut specs = Vec::new();
    for row in meta.universe {
        if row.delisted {
            continue;
        }
        let id = instrument_id(&row.name)?;
        anyhow::ensure!(
            indexes.insert(row.index) && ids.insert(id),
            "duplicate TxFlow listing {id}"
        );
        anyhow::ensure!(
            row.name == format!("{}-{}", row.base_currency, row.quote_currency),
            "TxFlow name and currency pair differ for {id}"
        );
        anyhow::ensure!(
            Decimal::from_str_exact(&row.price_tick)?
                == Decimal::from_str_exact(&row.price_precision)?,
            "TxFlow priceTick and pricePrecision differ for {id}"
        );
        let tick: Price = row.price_tick.parse().map_err(anyhow::Error::msg)?;
        let lot: Quantity = row.base_precision.parse().map_err(anyhow::Error::msg)?;
        let expected_lot = lot_from_decimals(row.sz_decimals)?;
        anyhow::ensure!(
            tick.is_positive() && lot.is_positive() && lot.as_decimal() == expected_lot,
            "TxFlow basePrecision {} disagrees with szDecimals {} for {id}",
            row.base_precision,
            row.sz_decimals
        );
        let quote = Currency::try_from_str(&row.quote_currency)
            .with_context(|| format!("unknown TxFlow quote currency {}", row.quote_currency))?;
        let settlement = Currency::try_from_str(&row.currency_type.to_ascii_uppercase())
            .with_context(|| format!("unknown TxFlow margin currency {}", row.currency_type))?;
        let max_quantity = row
            .max_limit_order_size
            .map(|max| Quantity::from_decimal_dp(Decimal::from(max), lot.precision))
            .transpose()?;
        let instrument = CryptoPerpetual::builder()
            .instrument_id(id)
            .raw_symbol(Symbol::new_checked(&row.name)?)
            .base_currency(Currency::get_or_create_crypto(row.base_currency.as_str()))
            .quote_currency(quote)
            .settlement_currency(settlement)
            .is_inverse(false)
            .price_precision(tick.precision)
            .size_precision(lot.precision)
            .price_increment(tick)
            .size_increment(lot)
            .lot_size(lot)
            .min_quantity(lot)
            .maybe_max_quantity(max_quantity)
            .ts_event(received)
            .ts_init(received)
            .build()
            .with_context(|| format!("invalid TxFlow market {id}"))?;
        specs.push(TickSpec {
            id,
            index: row.index,
            tick,
            lot,
        });
        out.push(InstrumentAny::CryptoPerpetual(instrument));
    }
    anyhow::ensure!(!out.is_empty(), "TxFlow returned no listed perpetuals");
    Ok((out, specs))
}

pub fn statuses(body: &[u8]) -> anyhow::Result<HashMap<u64, MarketStatusAction>> {
    let meta: PerpMeta = info_data(body)?;
    let mut out = HashMap::new();
    for row in meta.universe {
        let action = if row.delisted {
            MarketStatusAction::NotAvailableForTrading
        } else if row.halt_trading {
            MarketStatusAction::Halt
        } else {
            MarketStatusAction::Trading
        };
        anyhow::ensure!(
            out.insert(row.index, action).is_none(),
            "duplicate TxFlow index {}",
            row.index
        );
    }
    Ok(out)
}

fn lot_from_decimals(decimals: i32) -> anyhow::Result<Decimal> {
    if let Ok(scale) = u32::try_from(decimals) {
        anyhow::ensure!(scale <= 18, "TxFlow szDecimals {decimals} out of range");
        return Ok(Decimal::new(1, scale));
    }
    let power = 10_u64
        .checked_pow(decimals.unsigned_abs())
        .context("TxFlow szDecimals out of range")?;
    Ok(Decimal::from(power))
}

#[derive(Clone, Copy, Debug, Deserialize)]
pub struct Level<'a> {
    pub px: &'a str,
    pub sz: &'a str,
    pub n: u64,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DepthKind {
    Snapshot,
    Delta,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WireDepth<'a> {
    pub coin: &'a str,
    pub id: u64,
    pub time: u64,
    pub seq: u64,
    pub prev_seq: Option<u64>,
    #[serde(rename = "type")]
    pub kind: DepthKind,
    #[serde(borrow)]
    pub levels: [Vec<Level<'a>>; 2],
}

#[expect(clippy::as_conversions, reason = "fieldless enum to its u8 repr")]
const F_SNAPSHOT: u8 = RecordFlag::F_SNAPSHOT as u8;
#[expect(clippy::as_conversions, reason = "fieldless enum to its u8 repr")]
const F_LAST: u8 = RecordFlag::F_LAST as u8;

pub type Counted = (BookOrder, u32);

fn ordered(
    spec: TickSpec,
    levels: &[Vec<Level<'_>>; 2],
    zero_ok: bool,
) -> anyhow::Result<Vec<Counted>> {
    let mut orders = Vec::with_capacity(levels[0].len().saturating_add(levels[1].len()));
    for (side, rows) in [(OrderSide::Buy, &levels[0]), (OrderSide::Sell, &levels[1])] {
        let mut previous = None;
        for level in rows {
            if zero_ok
                && Decimal::from_str_exact(level.px)?.is_zero()
                && Decimal::from_str_exact(level.sz)?.is_zero()
            {
                continue;
            }
            let px = price(level.px, spec.tick)?;
            anyhow::ensure!(
                previous.is_none_or(|old| if side == OrderSide::Buy {
                    px < old
                } else {
                    px > old
                }),
                "unordered TxFlow depth for {}",
                spec.id
            );
            previous = Some(px);
            let qty = if zero_ok && Decimal::from_str_exact(level.sz)?.is_zero() {
                Quantity::zero(spec.lot.precision)
            } else {
                size(level.sz, spec.lot)?
            };
            let count = u32::try_from(level.n).context("TxFlow level count overflow")?;
            orders.push((BookOrder::new(side, px, qty, 0), count));
        }
    }
    Ok(orders)
}

fn snapshot_levels(spec: TickSpec, levels: &[Vec<Level<'_>>; 2]) -> anyhow::Result<Vec<Counted>> {
    let orders = ordered(spec, levels, false)?;
    if let (Some(bid), Some(ask)) = (
        orders.iter().find(|o| o.0.side == Some(OrderSide::Buy)),
        orders.iter().find(|o| o.0.side == Some(OrderSide::Sell)),
    ) {
        anyhow::ensure!(
            bid.0.price < ask.0.price,
            "crossed TxFlow snapshot for {}",
            spec.id
        );
    }
    Ok(orders)
}

fn snapshot_deltas(
    spec: TickSpec,
    orders: &[Counted],
    sequence: u64,
    event: UnixNanos,
    received: UnixNanos,
) -> anyhow::Result<OrderBookDeltas> {
    let mut deltas = Vec::with_capacity(orders.len().saturating_add(1));
    let mut clear = OrderBookDelta::clear(spec.id, sequence, event, received);
    clear.flags = F_SNAPSHOT;
    deltas.push(clear);
    for &(order, _) in orders {
        deltas.push(OrderBookDelta::new_checked(
            spec.id,
            BookAction::Add,
            order,
            F_SNAPSHOT,
            sequence,
            event,
            received,
        )?);
    }
    if let Some(delta) = deltas.last_mut() {
        delta.flags |= F_LAST;
    }
    OrderBookDeltas::new_checked(spec.id, deltas)
}

impl WireDepth<'_> {
    pub const fn is_snapshot(&self) -> bool {
        matches!(self.kind, DepthKind::Snapshot)
    }

    pub fn deltas(
        &self,
        spec: TickSpec,
        received: UnixNanos,
    ) -> anyhow::Result<Option<OrderBookDeltas>> {
        self.batch(spec, &self.levels(spec)?, received)
    }

    pub fn levels(&self, spec: TickSpec) -> anyhow::Result<Vec<Counted>> {
        anyhow::ensure!(
            self.id == spec.index,
            "wrong TxFlow book instrument {}",
            self.id
        );
        match self.kind {
            DepthKind::Snapshot => {
                anyhow::ensure!(self.prev_seq.is_none(), "TxFlow snapshot with prevSeq");
                snapshot_levels(spec, &self.levels)
            }
            DepthKind::Delta => {
                anyhow::ensure!(self.prev_seq.is_some(), "TxFlow delta without prevSeq");
                ordered(spec, &self.levels, true)
            }
        }
    }

    pub fn batch(
        &self,
        spec: TickSpec,
        orders: &[Counted],
        received: UnixNanos,
    ) -> anyhow::Result<Option<OrderBookDeltas>> {
        let event = millis(self.time)?;
        match self.kind {
            DepthKind::Snapshot => {
                snapshot_deltas(spec, orders, self.seq, event, received).map(Some)
            }
            DepthKind::Delta => {
                let mut deltas = Vec::with_capacity(orders.len());
                for &(order, _) in orders {
                    let action = if order.size.is_zero() {
                        BookAction::Delete
                    } else {
                        BookAction::Update
                    };
                    deltas.push(OrderBookDelta::new_checked(
                        spec.id, action, order, 0, self.seq, event, received,
                    )?);
                }
                let Some(last) = deltas.last_mut() else {
                    return Ok(None);
                };
                last.flags |= F_LAST;
                OrderBookDeltas::new_checked(spec.id, deltas).map(Some)
            }
        }
    }
}

#[derive(Debug, Deserialize)]
pub struct WireBbo<'a> {
    pub coin: &'a str,
    pub time: u64,
    #[serde(borrow)]
    pub bbo: [Option<Level<'a>>; 2],
}

impl WireBbo<'_> {
    pub fn quote(&self, spec: TickSpec, received: UnixNanos) -> anyhow::Result<Option<QuoteTick>> {
        let [Some(bid), Some(ask)] = self.bbo else {
            return Ok(None);
        };
        let bid_price = price(bid.px, spec.tick)?;
        let ask_price = price(ask.px, spec.tick)?;
        anyhow::ensure!(bid_price < ask_price, "crossed TxFlow BBO for {}", spec.id);
        Ok(Some(QuoteTick::new_checked(
            spec.id,
            bid_price,
            ask_price,
            size(bid.sz, spec.lot)?,
            size(ask.sz, spec.lot)?,
            millis(self.time)?,
            received,
        )?))
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WireTrade<'a> {
    pub coin: &'a str,
    pub instrument_id: Option<u64>,
    pub side: &'a str,
    pub px: &'a str,
    pub sz: &'a str,
    pub time: u64,
    pub tid: u64,
    #[serde(default, borrow)]
    pub hash: Option<&'a str>,
    #[serde(default, borrow)]
    pub users: Vec<&'a str>,
}

impl WireTrade<'_> {
    pub fn tick(&self, spec: TickSpec, received: UnixNanos) -> anyhow::Result<TradeTick> {
        anyhow::ensure!(
            self.instrument_id.is_none_or(|id| id == spec.index),
            "wrong TxFlow trade instrument {:?}",
            self.instrument_id
        );
        let side = match self.side {
            "B" => AggressorSide::Buy,
            "A" => AggressorSide::Sell,
            value => anyhow::bail!("invalid TxFlow taker side {value}"),
        };
        TradeTick::new_checked(
            spec.id,
            price(self.px, spec.tick)?,
            size(self.sz, spec.lot)?,
            side,
            TradeId::new_checked(self.tid.to_string())?,
            millis(self.time)?,
            received,
        )
    }
}

pub fn rest_trades(
    body: &[u8],
    spec: TickSpec,
    received: UnixNanos,
) -> anyhow::Result<Vec<TradeTick>> {
    let mut rows: Vec<WireTrade> = info_data(body)?;
    rows.sort_by_key(|row| (row.time, row.tid));
    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        anyhow::ensure!(
            row.instrument_id == Some(spec.index),
            "TxFlow REST trades for {:?} do not belong to {}",
            row.instrument_id,
            spec.id
        );
        let mut tick = row.tick(spec, received)?;
        tick.ts_init = tick.ts_event;
        out.push(tick);
    }
    Ok(out)
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WireCtxData<'a> {
    pub funding: &'a str,
    pub mark_px: &'a str,
    pub oracle_px: &'a str,
    pub block_time: Option<u64>,
    pub next_funding_time: Option<u64>,
}

#[derive(Debug, Deserialize)]
pub struct WireCtx<'a> {
    pub coin: &'a str,
    #[serde(borrow)]
    pub ctx: WireCtxData<'a>,
}

#[derive(Debug, Deserialize)]
pub struct WireAllCtxs<'a> {
    #[serde(borrow)]
    pub ctxs: Vec<WireCtx<'a>>,
}

fn reference(value: &str) -> anyhow::Result<Option<Price>> {
    if value.is_empty() {
        return Ok(None);
    }
    let decimal = Decimal::from_str_exact(value)?;
    anyhow::ensure!(
        decimal > Decimal::ZERO && decimal.normalize().scale() <= u32::from(FIXED_PRECISION),
        "unrepresentable TxFlow reference price {value}"
    );
    Ok(Some(Price::from_decimal_dp(decimal, FIXED_PRECISION)?))
}

impl WireCtxData<'_> {
    pub fn event_time(&self, received: UnixNanos) -> anyhow::Result<UnixNanos> {
        self.block_time.map_or(Ok(received), millis)
    }

    pub fn mark(
        &self,
        id: InstrumentId,
        received: UnixNanos,
    ) -> anyhow::Result<Option<MarkPriceUpdate>> {
        let event = self.event_time(received)?;
        Ok(reference(self.mark_px)?.map(|value| MarkPriceUpdate::new(id, value, event, received)))
    }

    pub fn index(
        &self,
        id: InstrumentId,
        received: UnixNanos,
    ) -> anyhow::Result<Option<IndexPriceUpdate>> {
        let event = self.event_time(received)?;
        Ok(reference(self.oracle_px)?
            .map(|value| IndexPriceUpdate::new(id, value, event, received)))
    }

    pub fn funding(
        &self,
        id: InstrumentId,
        received: UnixNanos,
    ) -> anyhow::Result<Option<FundingRateUpdate>> {
        if self.funding.is_empty() {
            return Ok(None);
        }
        let percent = Decimal::from_str_exact(self.funding)?;
        let rate = percent
            .checked_div(Decimal::ONE_HUNDRED)
            .context("TxFlow funding overflow")?;
        Ok(Some(FundingRateUpdate::new(
            id,
            rate,
            Some(FUNDING_INTERVAL_MINS),
            self.next_funding_time.map(millis).transpose()?,
            self.event_time(received)?,
            received,
        )))
    }
}

#[derive(Debug, Deserialize)]
struct RestBook<'a> {
    coin: &'a str,
    time: u64,
    #[serde(borrow)]
    levels: [Vec<Level<'a>>; 2],
}

pub fn rest_book(body: &[u8], spec: TickSpec, depth: Option<usize>) -> anyhow::Result<OrderBook> {
    let mut book: RestBook = info_data(body)?;
    anyhow::ensure!(
        book.coin == spec.id.symbol.as_str() || book.coin.parse().ok() == Some(spec.index),
        "wrong TxFlow REST book {} for {}",
        book.coin,
        spec.id
    );
    if let Some(depth) = depth {
        for side in &mut book.levels {
            side.truncate(depth);
        }
    }
    let event = millis(book.time)?;
    let orders = snapshot_levels(spec, &book.levels)?;
    let deltas = snapshot_deltas(spec, &orders, 0, event, event)?;
    let mut out = OrderBook::new(spec.id, BookType::L2_MBP);
    out.apply_deltas(&deltas)?;
    Ok(out)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CandleStat {
    pub coin: String,
    pub interval: String,
    pub open_ms: u64,
    pub close_ms: u64,
    pub trades: u64,
    pub volume: Decimal,
}

#[derive(Deserialize)]
struct WireCandle {
    s: String,
    i: String,
    t: u64,
    #[serde(rename = "T")]
    close: u64,
    n: u64,
    v: String,
    #[serde(default)]
    o: String,
    #[serde(default)]
    h: String,
    #[serde(default)]
    l: String,
    #[serde(default)]
    c: String,
}

pub const CANDLE_INTERVALS: [(&str, u64); 11] = [
    ("1m", 60_000),
    ("3m", 180_000),
    ("5m", 300_000),
    ("15m", 900_000),
    ("30m", 1_800_000),
    ("1h", 3_600_000),
    ("2h", 7_200_000),
    ("4h", 14_400_000),
    ("8h", 28_800_000),
    ("12h", 43_200_000),
    ("1d", 86_400_000),
];

pub fn candle_interval(bar_type: &BarType) -> anyhow::Result<(&'static str, u64)> {
    let spec = bar_type.spec();
    anyhow::ensure!(
        bar_type.is_standard()
            && bar_type.aggregation_source() == AggregationSource::External
            && spec.price_type == PriceType::Last,
        "TxFlow serves LAST EXTERNAL candles only, not {bar_type}"
    );
    let unit = match spec.aggregation {
        BarAggregation::Minute => 60_000,
        BarAggregation::Hour => 3_600_000,
        BarAggregation::Day => 86_400_000,
        _ => anyhow::bail!("TxFlow has no candle for {bar_type}"),
    };
    let length = u64::try_from(spec.step.get())
        .ok()
        .and_then(|step| step.checked_mul(unit));
    CANDLE_INTERVALS
        .iter()
        .find(|(_, ms)| Some(*ms) == length)
        .copied()
        .with_context(|| format!("TxFlow has no candle for {bar_type}"))
}

pub fn interval_open(ms: u64, length: u64) -> u64 {
    ms.saturating_sub(ms.checked_rem(length).unwrap_or(0))
}

pub fn bars(
    body: &[u8],
    spec: TickSpec,
    bar_type: BarType,
    replied: UnixNanos,
    received: Option<UnixNanos>,
) -> anyhow::Result<Vec<Bar>> {
    let (interval, length) = candle_interval(&bar_type)?;
    let coin = spec.index.to_string();
    let rows: Vec<WireCandle> = info_data(body)?;
    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        anyhow::ensure!(
            row.s == coin && row.i == interval && row.t.is_multiple_of(length),
            "TxFlow candle {} {} at {} does not fit {bar_type}",
            row.s,
            row.i,
            row.t
        );
        let end = row
            .t
            .checked_add(length)
            .context("TxFlow candle time overflow")?;
        anyhow::ensure!(
            row.close.checked_add(1) == Some(end),
            "TxFlow candle close {} does not end {bar_type} at {}",
            row.close,
            row.t
        );
        let event = millis(end)?;
        if event > replied {
            continue;
        }
        out.push(Bar::new_checked(
            bar_type,
            price(&row.o, spec.tick)?,
            price(&row.h, spec.tick)?,
            price(&row.l, spec.tick)?,
            price(&row.c, spec.tick)?,
            volume(&row.v, spec.lot)?,
            event,
            received.unwrap_or(event),
        )?);
    }
    out.sort_unstable_by_key(|bar| bar.ts_event);
    anyhow::ensure!(
        out.windows(2)
            .all(|pair| matches!(pair, [a, b] if a.ts_event < b.ts_event)),
        "duplicate TxFlow candle for {bar_type}"
    );
    Ok(out)
}

pub fn candles(body: &[u8]) -> anyhow::Result<Vec<CandleStat>> {
    let rows: Vec<WireCandle> = info_data(body)?;
    rows.into_iter()
        .map(|row| {
            Ok(CandleStat {
                coin: row.s,
                interval: row.i,
                open_ms: row.t,
                close_ms: row.close,
                trades: row.n,
                volume: Decimal::from_str_exact(&row.v)?,
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use nautilus_model::instruments::Instrument;

    #[derive(Deserialize)]
    struct Capture {
        ts_recv_ns: UnixNanos,
        raw: String,
    }

    #[derive(Deserialize)]
    struct Frame<'a> {
        #[serde(borrow)]
        data: &'a serde_json::value::RawValue,
    }

    fn rows(fixture: &str) -> anyhow::Result<Vec<Capture>> {
        fixture
            .lines()
            .map(|line| Ok(serde_json::from_str(line)?))
            .collect()
    }

    fn btc_spec() -> anyhow::Result<TickSpec> {
        let row: Capture = serde_json::from_str(include_str!("../test_data/perpMeta.jsonl"))?;
        let (_, specs) = instruments(row.raw.as_bytes(), row.ts_recv_ns)?;
        specs
            .into_iter()
            .find(|spec| spec.index == 1)
            .context("missing BTC-USDC")
    }

    #[test]
    fn perp_meta_maps_ticks_lots_and_negative_size_decimals() -> anyhow::Result<()> {
        let row: Capture = serde_json::from_str(include_str!("../test_data/perpMeta.jsonl"))?;
        let (defs, specs) = instruments(row.raw.as_bytes(), row.ts_recv_ns)?;
        assert_eq!(defs.len(), specs.len());
        let find = |name: &str| {
            defs.iter()
                .find(|def| def.id().symbol.as_str() == name)
                .with_context(|| format!("missing {name}"))
        };
        let InstrumentAny::CryptoPerpetual(btc) = find("BTC-USDC")? else {
            anyhow::bail!("BTC-USDC is not a perpetual")
        };
        assert_eq!(btc.id.to_string(), "BTC-USDC.TXFLOW");
        assert_eq!(btc.price_increment.to_string(), "0.1");
        assert_eq!(btc.size_increment.to_string(), "0.0001");
        assert_eq!(
            btc.max_quantity.map(|q| q.to_string()),
            Some("1000.0000".to_owned())
        );
        assert_eq!(btc.quote_currency.code.as_str(), "USDC");
        assert_eq!(btc.settlement_currency.code.as_str(), "USDC");
        let InstrumentAny::CryptoPerpetual(doge) = find("DOGE-USDC")? else {
            anyhow::bail!("DOGE-USDC is not a perpetual")
        };
        assert_eq!(doge.size_increment.to_string(), "10");
        assert_eq!(doge.price_increment.to_string(), "0.00001");
        Ok(())
    }

    #[test]
    fn equivalent_decimal_spellings_describe_the_same_tick() -> anyhow::Result<()> {
        let row: Capture = serde_json::from_str(include_str!("../test_data/perpMeta.jsonl"))?;
        let mut meta: serde_json::Value = serde_json::from_str(&row.raw)?;
        meta["data"]["universe"][0]["pricePrecision"] = serde_json::json!("0.10");
        instruments(&serde_json::to_vec(&meta)?, row.ts_recv_ns)?;
        meta["data"]["universe"][0]["pricePrecision"] = serde_json::json!("0.01");
        assert!(instruments(&serde_json::to_vec(&meta)?, row.ts_recv_ns).is_err());
        Ok(())
    }

    #[test]
    fn conflicting_names_cannot_alias_two_wire_indexes() -> anyhow::Result<()> {
        let row: Capture = serde_json::from_str(include_str!("../test_data/perpMeta.jsonl"))?;
        let mut meta: serde_json::Value = serde_json::from_str(&row.raw)?;
        let rows = meta["data"]["universe"]
            .as_array_mut()
            .context("universe")?;
        let mut duplicate = rows.first().context("missing market")?.clone();
        duplicate["index"] = serde_json::json!(9999);
        rows.push(duplicate);
        assert!(instruments(&serde_json::to_vec(&meta)?, row.ts_recv_ns).is_err());
        Ok(())
    }

    #[test]
    fn depth_snapshot_clears_then_deltas_update_and_delete() -> anyhow::Result<()> {
        let spec = btc_spec()?;
        let captured = rows(include_str!("../test_data/l2BookDepth.jsonl"))?;
        let mut book = OrderBook::new(spec.id, BookType::L2_MBP);
        let mut last = None;
        let mut kinds = (0, 0);
        for row in &captured {
            let frame: Frame = serde_json::from_str(&row.raw)?;
            let depth: WireDepth = serde_json::from_str(frame.data.get())?;
            if let Some(prior) = last {
                assert_eq!(depth.prev_seq.unwrap_or(prior), prior);
                assert_eq!(depth.seq, prior + 1);
            }
            last = Some(depth.seq);
            let Some(batch) = depth.deltas(spec, row.ts_recv_ns)? else {
                continue;
            };
            assert_eq!(batch.ts_init, row.ts_recv_ns);
            assert_eq!(batch.sequence, depth.seq);
            let first = batch.deltas.first().context("empty batch")?;
            if depth.is_snapshot() {
                kinds.0 += 1;
                assert_eq!(first.action, BookAction::Clear);
                assert_eq!(
                    batch.deltas.len(),
                    depth.levels[0].len() + depth.levels[1].len() + 1
                );
            } else {
                kinds.1 += 1;
                assert!(
                    batch
                        .deltas
                        .iter()
                        .all(|d| matches!(d.action, BookAction::Update | BookAction::Delete))
                );
            }
            book.apply_deltas(&batch)?;
            let (Some(bid), Some(ask)) = (book.best_bid_price(), book.best_ask_price()) else {
                anyhow::bail!("one-sided book");
            };
            assert!(bid < ask, "crossed at seq {}", depth.seq);
        }
        assert!(kinds.0 >= 1 && kinds.1 >= 1, "{kinds:?}");
        Ok(())
    }

    #[test]
    fn rebuilt_depth_matches_independent_l2book_top_twenty() -> anyhow::Result<()> {
        let spec = btc_spec()?;
        let mut book = OrderBook::new(spec.id, BookType::L2_MBP);
        for row in rows(include_str!("../test_data/l2BookDepth.jsonl"))? {
            let frame: Frame = serde_json::from_str(&row.raw)?;
            let depth: WireDepth = serde_json::from_str(frame.data.get())?;
            if let Some(batch) = depth.deltas(spec, row.ts_recv_ns)? {
                book.apply_deltas(&batch)?;
            }
        }
        let row: Capture = serde_json::from_str(include_str!("../test_data/l2Book.jsonl"))?;
        let frame: Frame = serde_json::from_str(&row.raw)?;
        let reference: RestBook = serde_json::from_str(frame.data.get())?;
        for (levels, ours) in [
            (
                &reference.levels[0],
                book.bids(Some(20)).collect::<Vec<_>>(),
            ),
            (
                &reference.levels[1],
                book.asks(Some(20)).collect::<Vec<_>>(),
            ),
        ] {
            assert_eq!(levels.len(), ours.len());
            for (theirs, ours) in levels.iter().zip(ours) {
                assert_eq!(ours.price.value, price(theirs.px, spec.tick)?);
                assert_eq!(ours.size_decimal(), Decimal::from_str_exact(theirs.sz)?);
            }
        }
        Ok(())
    }

    #[test]
    fn bbo_trade_and_context_keep_venue_values_and_clocks() -> anyhow::Result<()> {
        let spec = btc_spec()?;
        let row: Capture = serde_json::from_str(include_str!("../test_data/bbo.jsonl"))?;
        let frame: Frame = serde_json::from_str(&row.raw)?;
        let bbo: WireBbo = serde_json::from_str(frame.data.get())?;
        let quote = bbo.quote(spec, row.ts_recv_ns)?.context("one-sided BBO")?;
        let [Some(bid), Some(ask)] = bbo.bbo else {
            anyhow::bail!("fixture BBO is one-sided")
        };
        assert_eq!(quote.bid_price.to_string(), bid.px);
        assert_eq!(quote.ask_size.to_string(), ask.sz);
        assert_eq!(
            (quote.ts_event, quote.ts_init),
            (millis(bbo.time)?, row.ts_recv_ns)
        );

        let row: Capture = serde_json::from_str(include_str!("../test_data/trades.jsonl"))?;
        let frame: Frame = serde_json::from_str(&row.raw)?;
        let trades: Vec<WireTrade> = serde_json::from_str(frame.data.get())?;
        let wire = trades.first().context("empty trade frame")?;
        let tick = wire.tick(spec, row.ts_recv_ns)?;
        assert_eq!(tick.trade_id.to_string(), wire.tid.to_string());
        assert_eq!(tick.price.to_string(), wire.px);
        assert_eq!(tick.size.to_string(), wire.sz);
        assert_eq!(tick.ts_event, millis(wire.time)?);

        let row: Capture = serde_json::from_str(include_str!("../test_data/allAssetCtxs.jsonl"))?;
        let frame: Frame = serde_json::from_str(&row.raw)?;
        let all: WireAllCtxs = serde_json::from_str(frame.data.get())?;
        assert!(all.ctxs.len() > 200);
        let ctx = all
            .ctxs
            .iter()
            .find(|ctx| ctx.coin == "1")
            .context("missing BTC context")?;
        let event = millis(ctx.ctx.block_time.context("fixture blockTime")?)?;
        let mark = ctx.ctx.mark(spec.id, row.ts_recv_ns)?.context("mark")?;
        assert_eq!(
            mark.value.as_decimal(),
            Decimal::from_str_exact(ctx.ctx.mark_px)?
        );
        assert_eq!((mark.ts_event, mark.ts_init), (event, row.ts_recv_ns));
        let index = ctx.ctx.index(spec.id, row.ts_recv_ns)?.context("index")?;
        assert_eq!(
            index.value.as_decimal(),
            Decimal::from_str_exact(ctx.ctx.oracle_px)?
        );
        let funding = ctx
            .ctx
            .funding(spec.id, row.ts_recv_ns)?
            .context("funding")?;
        assert_eq!(
            funding.rate * Decimal::ONE_HUNDRED,
            Decimal::from_str_exact(ctx.ctx.funding)?
        );
        assert_eq!(funding.interval, Some(60));
        assert_eq!(
            funding.next_funding_ns,
            Some(millis(
                ctx.ctx
                    .next_funding_time
                    .context("fixture nextFundingTime")?
            )?)
        );
        Ok(())
    }

    #[test]
    fn new_connection_restarts_from_unrelated_snapshot_sequence() -> anyhow::Result<()> {
        let spec = btc_spec()?;
        let mut seqs = Vec::new();
        for fixture in [
            include_str!("../test_data/reconnect-l2BookDepth.jsonl"),
            include_str!("../test_data/l2BookDepth.jsonl"),
        ] {
            let row: Capture = serde_json::from_str(fixture.lines().next().context("empty")?)?;
            let frame: Frame = serde_json::from_str(&row.raw)?;
            let depth: WireDepth = serde_json::from_str(frame.data.get())?;
            assert!(depth.is_snapshot() && depth.prev_seq.is_none());
            let batch = depth
                .deltas(spec, row.ts_recv_ns)?
                .context("empty snapshot")?;
            assert_eq!(
                batch.deltas.first().map(|d| d.action),
                Some(BookAction::Clear)
            );
            seqs.push(depth.seq);
        }
        assert!(
            seqs[0] > seqs[1],
            "captured connections should not share a sequence: {seqs:?}"
        );
        Ok(())
    }

    #[test]
    fn zero_price_placeholder_in_delta_is_skipped() -> anyhow::Result<()> {
        let spec = btc_spec()?;
        let row: Capture =
            serde_json::from_str(include_str!("../test_data/delta-zero-price-ask.jsonl"))?;
        let frame: Frame = serde_json::from_str(&row.raw)?;
        let depth: WireDepth = serde_json::from_str(frame.data.get())?;
        let placeholders = depth.levels[1]
            .iter()
            .filter(|l| l.px.trim_end_matches(['0', '.']).is_empty())
            .count();
        assert_eq!(placeholders, 1);
        let batch = depth.deltas(spec, row.ts_recv_ns)?.context("empty delta")?;
        assert_eq!(
            batch.deltas.len(),
            depth.levels[0].len() + depth.levels[1].len() - 1
        );
        assert!(batch.deltas.iter().all(|d| d.order.price.is_positive()));
        let snapshot = r#"{"coin":"BTC-USDC","id":1,"time":1,"seq":2,"prevSeq":null,"type":"snapshot","levels":[[],[{"px":"0.0","sz":"0.0000","n":0}]]}"#;
        assert!(
            serde_json::from_str::<WireDepth>(snapshot)?
                .deltas(spec, 0.into())
                .is_err()
        );
        Ok(())
    }

    #[test]
    fn misfit_and_crossed_payloads_are_errors() -> anyhow::Result<()> {
        let spec = btc_spec()?;
        let off_tick = r#"{"coin":"BTC-USDC","instrumentId":1,"side":"B","px":"60000.05","sz":"0.0001","time":1,"tid":1,"hash":"0x"}"#;
        assert!(
            serde_json::from_str::<WireTrade>(off_tick)?
                .tick(spec, 0.into())
                .is_err()
        );
        let crossed = r#"{"coin":"1","time":1,"bbo":[{"px":"10.1","sz":"1","n":1},{"px":"10.0","sz":"1","n":1}]}"#;
        assert!(
            serde_json::from_str::<WireBbo>(crossed)?
                .quote(spec, 0.into())
                .is_err()
        );
        let one_sided = r#"{"coin":"1","time":1,"bbo":[null,{"px":"10.0","sz":"1","n":1}]}"#;
        assert!(
            serde_json::from_str::<WireBbo>(one_sided)?
                .quote(spec, 0.into())?
                .is_none()
        );
        let empty = r#"{"coin":"BTC-USDC","id":1,"time":1,"seq":2,"prevSeq":1,"type":"delta","levels":[[],[]]}"#;
        assert!(
            serde_json::from_str::<WireDepth>(empty)?
                .deltas(spec, 0.into())?
                .is_none()
        );
        Ok(())
    }

    #[test]
    fn rest_book_requires_the_requested_market_and_success_code() -> anyhow::Result<()> {
        let spec = btc_spec()?;
        let row: Capture = serde_json::from_str(include_str!("../test_data/rest-l2Book.jsonl"))?;
        let mut reply: serde_json::Value = serde_json::from_str(&row.raw)?;
        reply["data"]["coin"] = serde_json::json!("ETH-USDC");
        assert!(rest_book(&serde_json::to_vec(&reply)?, spec, None).is_err());
        reply["data"]["coin"] = serde_json::json!("1");
        assert!(rest_book(&serde_json::to_vec(&reply)?, spec, None).is_ok());
        reply["code"] = serde_json::json!(1);
        assert!(rest_book(&serde_json::to_vec(&reply)?, spec, None).is_err());
        Ok(())
    }

    #[test]
    fn candles_become_closed_last_external_bars() -> anyhow::Result<()> {
        let spec = btc_spec()?;
        let row: Capture =
            serde_json::from_str(include_str!("../test_data/rest-candleSnapshot.jsonl"))?;
        let bar_type: BarType = "BTC-USDC.TXFLOW-1-MINUTE-LAST-EXTERNAL"
            .parse()
            .map_err(anyhow::Error::msg)?;
        let rows: serde_json::Value = serde_json::from_str(&row.raw)?;
        let first = &rows["data"][0];
        let open = first["t"].as_u64().context("open")?;
        let all = bars(
            row.raw.as_bytes(),
            spec,
            bar_type,
            UnixNanos::from(u64::MAX),
            None,
        )?;
        assert_eq!(all.len(), rows["data"].as_array().context("rows")?.len());
        let bar = all.first().context("bar")?;
        assert_eq!(bar.ts_event, millis(open + 60_000)?);
        assert_eq!(bar.ts_init, bar.ts_event);
        assert_eq!(
            bar.open.as_decimal(),
            Decimal::from_str_exact(first["o"].as_str().context("o")?)?
        );
        assert_eq!(
            bar.close.as_decimal(),
            Decimal::from_str_exact(first["c"].as_str().context("c")?)?
        );
        let cut = bars(
            row.raw.as_bytes(),
            spec,
            bar_type,
            bar.ts_event,
            Some(7.into()),
        )?;
        assert_eq!(cut.len(), 1);
        assert_eq!(cut.first().map(|bar| bar.ts_init), Some(7.into()));
        let hour: BarType = "BTC-USDC.TXFLOW-1-HOUR-LAST-EXTERNAL"
            .parse()
            .map_err(anyhow::Error::msg)?;
        assert_eq!(candle_interval(&hour)?, ("1h", 3_600_000));
        assert!(
            bars(
                row.raw.as_bytes(),
                spec,
                hour,
                UnixNanos::from(u64::MAX),
                None
            )
            .is_err()
        );
        for unsupported in [
            "BTC-USDC.TXFLOW-2-MINUTE-LAST-EXTERNAL",
            "BTC-USDC.TXFLOW-1-MINUTE-MID-EXTERNAL",
            "BTC-USDC.TXFLOW-1-MINUTE-LAST-INTERNAL",
            "BTC-USDC.TXFLOW-100-TICK-LAST-EXTERNAL",
        ] {
            let bar_type: BarType = unsupported.parse().map_err(anyhow::Error::msg)?;
            assert!(candle_interval(&bar_type).is_err(), "{unsupported}");
        }
        Ok(())
    }

    #[test]
    fn quiet_candle_keeps_zero_volume() -> anyhow::Result<()> {
        let spec = btc_spec()?;
        let bar_type: BarType = "BTC-USDC.TXFLOW-1-MINUTE-LAST-EXTERNAL"
            .parse()
            .map_err(anyhow::Error::msg)?;
        let body = r#"{"success":true,"code":0,"data":[{"t":60000,"T":119999,"o":"10.0","h":"10.0","l":"10.0","c":"10.0","v":"0","n":0,"s":"1","i":"1m"}]}"#;
        let quiet = bars(
            body.as_bytes(),
            spec,
            bar_type,
            UnixNanos::from(u64::MAX),
            None,
        )?;
        assert!(quiet.first().is_some_and(|bar| bar.volume.is_zero()));
        Ok(())
    }

    #[test]
    fn perp_meta_flags_become_market_status() -> anyhow::Result<()> {
        let row: Capture = serde_json::from_str(include_str!("../test_data/perpMeta.jsonl"))?;
        let mut meta: serde_json::Value = serde_json::from_str(&row.raw)?;
        let rows = meta["data"]["universe"]
            .as_array_mut()
            .context("universe")?;
        rows[0]["haltTrading"] = serde_json::json!(true);
        rows[1]["haltTrading"] = serde_json::json!(true);
        rows[1]["delisted"] = serde_json::json!(true);
        let (halted, delisted, open) = (
            rows[0]["index"].as_u64().context("index")?,
            rows[1]["index"].as_u64().context("index")?,
            rows[2]["index"].as_u64().context("index")?,
        );
        let found = statuses(&serde_json::to_vec(&meta)?)?;
        assert_eq!(found.get(&halted), Some(&MarketStatusAction::Halt));
        assert_eq!(
            found.get(&delisted),
            Some(&MarketStatusAction::NotAvailableForTrading)
        );
        assert_eq!(found.get(&open), Some(&MarketStatusAction::Trading));
        Ok(())
    }

    #[test]
    fn rest_trades_keep_rest_ids_in_time_order() -> anyhow::Result<()> {
        let spec = btc_spec()?;
        let body = r#"{"success":true,"code":0,"data":[
            {"coin":"BTC","instrumentId":1,"side":"A","px":"60000.0","sz":"0.0010","time":20,"hash":"0x2","tid":400000000000002,"users":[]},
            {"coin":"BTC","instrumentId":1,"side":"B","px":"60000.1","sz":"0.0020","time":10,"hash":"0x1","tid":400000000000001,"users":[]}]}"#;
        let trades = rest_trades(body.as_bytes(), spec, 5.into())?;
        let ids: Vec<_> = trades.iter().map(|t| t.trade_id.to_string()).collect();
        assert_eq!(ids, ["400000000000001", "400000000000002"]);
        assert!(trades.iter().all(|t| t.ts_init == t.ts_event));
        let wrong = body.replace(
            r#""instrumentId":1,"side":"A""#,
            r#""instrumentId":2,"side":"A""#,
        );
        assert!(rest_trades(wrong.as_bytes(), spec, 5.into()).is_err());
        Ok(())
    }

    #[test]
    fn rest_trades_order_same_millisecond_fills_by_tid_and_allow_null_hashes() -> anyhow::Result<()>
    {
        let spec = btc_spec()?;
        let body = r#"{"success":true,"code":0,"data":[
            {"coin":"BTC","instrumentId":1,"side":"A","px":"60000.0","sz":"0.0010","time":20,"hash":null,"tid":1002,"users":[]},
            {"coin":"BTC","instrumentId":1,"side":"B","px":"60000.1","sz":"0.0020","time":20,"tid":1001,"users":[]}]}"#;
        let trades = rest_trades(body.as_bytes(), spec, 5.into())?;
        let ids: Vec<_> = trades.iter().map(|t| t.trade_id.to_string()).collect();
        assert_eq!(ids, ["1001", "1002"]);
        Ok(())
    }

    #[test]
    fn rest_book_and_candles_decode() -> anyhow::Result<()> {
        let spec = btc_spec()?;
        let row: Capture = serde_json::from_str(include_str!("../test_data/rest-l2Book.jsonl"))?;
        let book = rest_book(row.raw.as_bytes(), spec, Some(5))?;
        assert_eq!(book.bids(None).count(), 5);
        assert_eq!(book.asks(None).count(), 5);
        let row: Capture =
            serde_json::from_str(include_str!("../test_data/rest-candleSnapshot.jsonl"))?;
        let bars = candles(row.raw.as_bytes())?;
        assert_ne!(bars.len(), 0);
        assert!(bars.iter().all(|bar| bar.close_ms > bar.open_ms));
        Ok(())
    }
}
