//! Pure GRVT `full` encoding decoders: instruments, JSON-RPC envelopes, `v1.book.d` snapshots and
//! deltas, `v1.trade`, and the merged `v1.mini.d` / `v1.ticker.d` state. No network or clock access;
//! callers pass the local receive time. Numeric fields are accepted as JSON strings or numbers
//! because the docs show both. Market-data sizes use the instrument's `base_decimals`: fills and
//! candle volumes can be finer than `min_size` (BTC trade `224714403-1` was 0.000552948), so
//! `min_size` is only the order lot and minimum. Ticker `funding_rate` is in percentage points
//! (the REST funding history says so and carries the same values), so it is divided by 100.
use std::collections::HashSet;

use anyhow::Context;
use nautilus_core::UnixNanos;
use nautilus_model::{
    data::{
        BookOrder, Data, FundingRateUpdate, IndexPriceUpdate, MarkPriceUpdate, OrderBookDelta,
        OrderBookDeltas, QuoteTick, TradeTick,
    },
    enums::{AggressorSide, BookAction, OrderSide, RecordFlag},
    identifiers::{InstrumentId, Symbol, TradeId},
    instruments::{CryptoPerpetual, InstrumentAny},
    types::{Currency, Money, Price, Quantity, fixed::FIXED_PRECISION},
};
use rust_decimal::Decimal;
use serde::{Deserialize, Deserializer};
use serde_json::value::RawValue;

use crate::common::{
    increment, instrument_id, is_zero, nanos, percent_rate, price, reference_price, size,
};

#[derive(Clone, Copy, Debug)]
pub struct TickSpec {
    pub id: InstrumentId,
    pub tick: Price,
    pub size: Quantity,
    pub min_size: Quantity,
    pub funding_minutes: Option<u16>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Text<'a>(pub(crate) &'a str);

impl<'de: 'a, 'a> Deserialize<'de> for Text<'a> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = <&'a RawValue>::deserialize(deserializer)?.get();
        Ok(Self(
            raw.strip_prefix('"')
                .and_then(|inner| inner.strip_suffix('"'))
                .unwrap_or(raw),
        ))
    }
}

#[derive(Debug, Deserialize)]
struct WireInstrument<'a> {
    instrument: &'a str,
    base: &'a str,
    quote: &'a str,
    kind: &'a str,
    #[serde(borrow)]
    tick_size: Text<'a>,
    #[serde(borrow)]
    min_size: Text<'a>,
    #[serde(borrow)]
    min_notional: Option<Text<'a>>,
    base_decimals: u8,
    funding_interval_hours: Option<u16>,
    status: Option<&'a str>,
}

#[derive(Debug, Deserialize)]
struct Envelope<T> {
    result: T,
}

#[derive(Clone, Debug)]
pub struct Listing {
    pub instrument: InstrumentAny,
    pub spec: TickSpec,
}

pub fn instruments(body: &[u8], received: UnixNanos) -> anyhow::Result<Vec<Listing>> {
    let rows: Envelope<Vec<WireInstrument>> = serde_json::from_slice(body)?;
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for row in rows.result {
        if row.kind != "PERPETUAL" || row.status.is_some_and(|status| status != "ACTIVE") {
            continue;
        }
        let id = instrument_id(row.instrument)?;
        anyhow::ensure!(seen.insert(id), "duplicate GRVT listing {id}");
        anyhow::ensure!(
            row.instrument.split('_').take(2).eq([row.base, row.quote]),
            "GRVT instrument and currency pair differ for {id}"
        );
        let tick: Price = increment(row.tick_size.0)?;
        let min_size: Quantity = increment(row.min_size.0)?;
        anyhow::ensure!(
            row.base_decimals <= FIXED_PRECISION.min(9) && min_size.precision <= row.base_decimals,
            "GRVT base decimals {} do not cover min size {min_size} for {id}",
            row.base_decimals
        );
        let step = Quantity::from_decimal_dp(
            Decimal::new(1, u32::from(row.base_decimals)),
            row.base_decimals,
        )?;
        let quote = Currency::get_or_create_crypto(row.quote);
        let min_notional = row
            .min_notional
            .map(|value| {
                anyhow::Ok(Money::from_decimal(
                    Decimal::from_str_exact(value.0)?,
                    quote,
                )?)
            })
            .transpose()
            .with_context(|| format!("invalid GRVT min notional for {id}"))?;
        let instrument = CryptoPerpetual::builder()
            .instrument_id(id)
            .raw_symbol(Symbol::new_checked(row.instrument)?)
            .base_currency(Currency::get_or_create_crypto(row.base))
            .quote_currency(quote)
            .settlement_currency(quote)
            .is_inverse(false)
            .price_precision(tick.precision)
            .size_precision(step.precision)
            .price_increment(tick)
            .size_increment(step)
            .lot_size(min_size)
            .min_quantity(min_size)
            .maybe_min_notional(min_notional)
            .ts_event(received)
            .ts_init(received)
            .build()
            .with_context(|| format!("invalid GRVT market {id}"))?;
        out.push(Listing {
            instrument: InstrumentAny::CryptoPerpetual(instrument),
            spec: TickSpec {
                id,
                tick,
                size: step,
                min_size,
                funding_minutes: row
                    .funding_interval_hours
                    .and_then(|hours| hours.checked_mul(60)),
            },
        });
    }
    anyhow::ensure!(!out.is_empty(), "GRVT returned no active perpetuals");
    Ok(out)
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(crate) enum Channel {
    Trades,
    Quotes,
    Depth,
    Mark,
    Index,
    Funding,
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(crate) enum Stream {
    Book,
    Trade,
    Mini,
    Ticker,
}

impl Channel {
    pub(crate) const fn stream(self) -> Stream {
        match self {
            Self::Depth => Stream::Book,
            Self::Trades => Stream::Trade,
            Self::Quotes | Self::Mark | Self::Index => Stream::Mini,
            Self::Funding => Stream::Ticker,
        }
    }
}

impl Stream {
    pub(crate) const ALL: [Self; 4] = [Self::Book, Self::Trade, Self::Mini, Self::Ticker];

    pub(crate) const fn wire(self) -> &'static str {
        match self {
            Self::Book => "v1.book.d",
            Self::Trade => "v1.trade",
            Self::Mini => "v1.mini.d",
            Self::Ticker => "v1.ticker.d",
        }
    }

    pub(crate) fn from_wire(value: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|stream| stream.wire() == value)
    }
}

#[derive(Debug, Deserialize)]
pub(crate) struct Message<'a> {
    pub stream: Option<&'a str>,
    pub selector: Option<&'a str>,
    #[serde(borrow)]
    pub sequence_number: Option<Text<'a>>,
    #[serde(borrow)]
    pub prev_sequence_number: Option<Text<'a>>,
    #[serde(borrow)]
    pub feed: Option<&'a RawValue>,
    #[serde(borrow)]
    pub result: Option<&'a RawValue>,
    #[serde(borrow)]
    pub error: Option<&'a RawValue>,
    pub code: Option<i64>,
    pub method: Option<&'a str>,
    pub id: Option<u64>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct SubscribeResult<'a> {
    pub stream: &'a str,
    #[serde(borrow, default)]
    pub subs: Vec<&'a str>,
    #[serde(borrow, default)]
    pub num_snapshots: Vec<Text<'a>>,
    #[serde(borrow, default)]
    pub latest_sequence_number: Vec<Text<'a>>,
}

impl<'a> SubscribeResult<'a> {
    pub(crate) fn anchors(&self) -> anyhow::Result<Vec<(&'a str, u64, u64)>> {
        anyhow::ensure!(
            self.num_snapshots.len() == self.subs.len()
                && self.latest_sequence_number.len() == self.subs.len(),
            "GRVT subscribe reply arrays do not match its subs"
        );
        self.subs
            .iter()
            .zip(&self.latest_sequence_number)
            .zip(&self.num_snapshots)
            .map(|((sub, latest), snapshots)| Ok((*sub, number(*latest)?, number(*snapshots)?)))
            .collect()
    }
}

fn number(text: Text<'_>) -> anyhow::Result<u64> {
    text.0
        .parse()
        .with_context(|| format!("invalid GRVT sequence {text:?}"))
}

pub(crate) enum Frame<'a> {
    Feed {
        stream: Stream,
        selector: &'a str,
        sequence: u64,
        prev: u64,
        feed: &'a str,
    },
    Subscribed {
        request: Option<u64>,
        result: SubscribeResult<'a>,
    },
    Other,
}

pub(crate) fn frame(text: &str) -> anyhow::Result<Frame<'_>> {
    let message: Message = serde_json::from_str(text)?;
    anyhow::ensure!(
        message.error.is_none() && message.code.is_none(),
        "GRVT request failed: {text}"
    );
    if let (Some(stream), Some(selector), Some(sequence), Some(prev), Some(feed)) = (
        message.stream,
        message.selector,
        message.sequence_number,
        message.prev_sequence_number,
        message.feed,
    ) {
        let Some(stream) = Stream::from_wire(stream) else {
            return Ok(Frame::Other);
        };
        return Ok(Frame::Feed {
            stream,
            selector,
            sequence: number(sequence)?,
            prev: number(prev)?,
            feed: feed.get(),
        });
    }
    if let Some(result) = message.result
        && message.method.is_none_or(|method| method == "subscribe")
    {
        let result: SubscribeResult = serde_json::from_str(result.get())?;
        if Stream::from_wire(result.stream).is_some() {
            return Ok(Frame::Subscribed {
                request: message.id,
                result,
            });
        }
    }
    Ok(Frame::Other)
}

pub(crate) fn selector_instrument(selector: &str) -> &str {
    selector.split_once('@').map_or(selector, |(name, _)| name)
}

#[derive(Debug, Deserialize)]
pub(crate) struct WireLevel<'a> {
    #[serde(borrow)]
    price: Text<'a>,
    #[serde(borrow)]
    size: Text<'a>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct WireBook<'a> {
    #[serde(borrow)]
    event_time: Text<'a>,
    pub instrument: &'a str,
    #[serde(borrow)]
    bids: Vec<WireLevel<'a>>,
    #[serde(borrow)]
    asks: Vec<WireLevel<'a>>,
}

#[expect(clippy::as_conversions, reason = "fieldless enum to its u8 repr")]
const F_SNAPSHOT: u8 = RecordFlag::F_SNAPSHOT as u8;
#[expect(clippy::as_conversions, reason = "fieldless enum to its u8 repr")]
const F_LAST: u8 = RecordFlag::F_LAST as u8;

impl WireBook<'_> {
    pub(crate) fn truncate(&mut self, depth: usize) {
        self.bids.truncate(depth);
        self.asks.truncate(depth);
    }

    pub(crate) fn levels(&self) -> usize {
        self.bids.len().saturating_add(self.asks.len())
    }

    pub(crate) fn snapshot(
        &self,
        spec: TickSpec,
        sequence: u64,
        received: UnixNanos,
    ) -> anyhow::Result<OrderBookDeltas> {
        self.check(spec)?;
        let event = nanos(self.event_time.0)?;
        let mut deltas = Vec::with_capacity(self.levels().saturating_add(1));
        let mut clear = OrderBookDelta::clear(spec.id, sequence, event, received);
        clear.flags = F_SNAPSHOT;
        deltas.push(clear);
        for (side, levels) in [(OrderSide::Buy, &self.bids), (OrderSide::Sell, &self.asks)] {
            let mut previous = None;
            for level in levels {
                let px = price(level.price.0, spec.tick)?;
                anyhow::ensure!(
                    previous.is_none_or(|old| if side == OrderSide::Buy {
                        px < old
                    } else {
                        px > old
                    }),
                    "unordered GRVT snapshot for {}",
                    spec.id
                );
                previous = Some(px);
                let order = BookOrder::new(side, px, size(level.size.0, spec.size)?, 0);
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
        }
        if let (Some(bid), Some(ask)) = (self.bids.first(), self.asks.first()) {
            anyhow::ensure!(
                price(bid.price.0, spec.tick)? < price(ask.price.0, spec.tick)?,
                "crossed GRVT snapshot for {}",
                spec.id
            );
        }
        if let Some(last) = deltas.last_mut() {
            last.flags |= F_LAST;
        }
        OrderBookDeltas::new_checked(spec.id, deltas)
    }

    pub(crate) fn update(
        &self,
        spec: TickSpec,
        sequence: u64,
        received: UnixNanos,
    ) -> anyhow::Result<Option<OrderBookDeltas>> {
        self.check(spec)?;
        let event = nanos(self.event_time.0)?;
        let mut deltas = Vec::with_capacity(self.levels());
        for (side, levels) in [(OrderSide::Buy, &self.bids), (OrderSide::Sell, &self.asks)] {
            for level in levels {
                let px = price(level.price.0, spec.tick)?;
                let (action, amount) = if is_zero(level.size.0)? {
                    (BookAction::Delete, Quantity::zero(spec.size.precision))
                } else {
                    (BookAction::Update, size(level.size.0, spec.size)?)
                };
                deltas.push(OrderBookDelta::new_checked(
                    spec.id,
                    action,
                    BookOrder::new(side, px, amount, 0),
                    0,
                    sequence,
                    event,
                    received,
                )?);
            }
        }
        let Some(last) = deltas.last_mut() else {
            return Ok(None);
        };
        last.flags |= F_LAST;
        Ok(Some(OrderBookDeltas::new_checked(spec.id, deltas)?))
    }

    fn check(&self, spec: TickSpec) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.instrument == spec.id.symbol.as_str(),
            "wrong GRVT book instrument {}",
            self.instrument
        );
        Ok(())
    }
}

#[derive(Debug, Deserialize)]
pub struct WireTrade<'a> {
    #[serde(borrow)]
    event_time: Text<'a>,
    pub instrument: &'a str,
    is_taker_buyer: bool,
    #[serde(borrow)]
    size: Text<'a>,
    #[serde(borrow)]
    price: Text<'a>,
    pub trade_id: &'a str,
}

pub(crate) type TradeKey = (u64, u32);

pub(crate) fn trade_key(trade_id: &str) -> anyhow::Result<TradeKey> {
    let (execution, fill) = trade_id.split_once('-').unwrap_or((trade_id, "0"));
    Ok((
        execution
            .parse()
            .with_context(|| format!("invalid GRVT trade id {trade_id}"))?,
        fill.parse()
            .with_context(|| format!("invalid GRVT trade id {trade_id}"))?,
    ))
}

impl WireTrade<'_> {
    pub(crate) fn key(&self) -> anyhow::Result<TradeKey> {
        trade_key(self.trade_id)
    }

    pub fn tick(&self, spec: TickSpec, received: UnixNanos) -> anyhow::Result<TradeTick> {
        anyhow::ensure!(
            self.instrument == spec.id.symbol.as_str(),
            "wrong GRVT trade instrument {}",
            self.instrument
        );
        TradeTick::new_checked(
            spec.id,
            price(self.price.0, spec.tick)?,
            size(self.size.0, spec.size)?,
            if self.is_taker_buyer {
                AggressorSide::Buy
            } else {
                AggressorSide::Sell
            },
            TradeId::new_checked(self.trade_id)?,
            nanos(self.event_time.0)?,
            received,
        )
    }
}

#[derive(Debug, Default, Deserialize)]
pub(crate) struct WireTicker<'a> {
    #[serde(borrow)]
    event_time: Option<Text<'a>>,
    instrument: Option<&'a str>,
    #[serde(borrow)]
    mark_price: Option<Text<'a>>,
    #[serde(borrow)]
    index_price: Option<Text<'a>>,
    #[serde(borrow)]
    best_bid_price: Option<Text<'a>>,
    #[serde(borrow)]
    best_bid_size: Option<Text<'a>>,
    #[serde(borrow)]
    best_ask_price: Option<Text<'a>>,
    #[serde(borrow)]
    best_ask_size: Option<Text<'a>>,
    #[serde(borrow)]
    funding_rate: Option<Text<'a>>,
    #[serde(borrow)]
    next_funding_time: Option<Text<'a>>,
    funding_interval_hours: Option<u16>,
}

fn nonempty(field: Option<Text<'_>>) -> Option<&str> {
    field.map(|value| value.0).filter(|value| !value.is_empty())
}

#[derive(Debug, Default)]
pub(crate) struct TopOfBook {
    bid_price: Option<Price>,
    bid_size: Option<Quantity>,
    ask_price: Option<Price>,
    ask_size: Option<Quantity>,
    quoted: Option<(Price, Quantity, Price, Quantity)>,
}

fn optional_price(value: &str, spec: TickSpec) -> anyhow::Result<Option<Price>> {
    if value.is_empty() || is_zero(value)? {
        return Ok(None);
    }
    price(value, spec.tick).map(Some)
}

fn optional_size(value: &str, spec: TickSpec) -> anyhow::Result<Option<Quantity>> {
    if value.is_empty() || is_zero(value)? {
        return Ok(None);
    }
    size(value, spec.size).map(Some)
}

impl TopOfBook {
    pub(crate) fn apply(
        &mut self,
        feed: &str,
        snapshot: bool,
        spec: TickSpec,
        wants: impl Fn(Channel) -> bool,
        received: UnixNanos,
    ) -> anyhow::Result<Vec<Data>> {
        let wire: WireTicker = serde_json::from_str(feed)?;
        anyhow::ensure!(
            wire.instrument
                .is_none_or(|name| name == spec.id.symbol.as_str()),
            "wrong GRVT ticker instrument"
        );
        let event = nanos(wire.event_time.context("missing GRVT ticker event_time")?.0)?;
        if snapshot {
            *self = Self::default();
        }
        if let Some(value) = wire.best_bid_price {
            self.bid_price = optional_price(value.0, spec)?;
        }
        if let Some(value) = wire.best_bid_size {
            self.bid_size = optional_size(value.0, spec)?;
        }
        if let Some(value) = wire.best_ask_price {
            self.ask_price = optional_price(value.0, spec)?;
        }
        if let Some(value) = wire.best_ask_size {
            self.ask_size = optional_size(value.0, spec)?;
        }
        let mut out = Vec::new();
        if wants(Channel::Quotes)
            && let (Some((bid, bid_size)), Some((ask, ask_size))) = (
                self.bid_price.zip(self.bid_size),
                self.ask_price.zip(self.ask_size),
            )
            && bid < ask
            && self.quoted != Some((bid, bid_size, ask, ask_size))
        {
            self.quoted = Some((bid, bid_size, ask, ask_size));
            out.push(Data::Quote(QuoteTick::new_checked(
                spec.id, bid, ask, bid_size, ask_size, event, received,
            )?));
        }
        if wants(Channel::Mark)
            && let Some(value) = nonempty(wire.mark_price)
        {
            out.push(Data::MarkPrice(MarkPriceUpdate::new(
                spec.id,
                reference_price(value)?,
                event,
                received,
            )));
        }
        if wants(Channel::Index)
            && let Some(value) = nonempty(wire.index_price)
        {
            out.push(Data::IndexPrice(IndexPriceUpdate::new(
                spec.id,
                reference_price(value)?,
                event,
                received,
            )));
        }
        Ok(out)
    }
}

#[derive(Debug, Default)]
pub(crate) struct Funding {
    rate: Option<Decimal>,
    next: Option<UnixNanos>,
    minutes: Option<u16>,
}

impl Funding {
    pub(crate) fn apply(
        &mut self,
        feed: &str,
        snapshot: bool,
        spec: TickSpec,
        received: UnixNanos,
    ) -> anyhow::Result<Option<FundingRateUpdate>> {
        let wire: WireTicker = serde_json::from_str(feed)?;
        anyhow::ensure!(
            wire.instrument
                .is_none_or(|name| name == spec.id.symbol.as_str()),
            "wrong GRVT ticker instrument"
        );
        let event = nanos(wire.event_time.context("missing GRVT ticker event_time")?.0)?;
        let before = (self.rate, self.next, self.minutes);
        if snapshot {
            *self = Self {
                minutes: spec.funding_minutes,
                ..Self::default()
            };
        }
        if let Some(value) = wire.funding_rate {
            self.rate = nonempty(Some(value)).map(percent_rate).transpose()?;
        }
        if let Some(value) = wire.next_funding_time {
            self.next = nonempty(Some(value)).map(nanos).transpose()?;
        }
        if let Some(hours) = wire.funding_interval_hours {
            self.minutes = hours.checked_mul(60);
        }
        let Some(rate) = self.rate else {
            return Ok(None);
        };
        if !snapshot && before == (self.rate, self.next, self.minutes) {
            return Ok(None);
        }
        Ok(Some(FundingRateUpdate::new(
            spec.id,
            rate,
            self.minutes,
            self.next,
            event,
            received,
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Deserialize)]
    struct Capture {
        ts_recv_ns: u64,
        raw: String,
    }

    fn rows(text: &str) -> anyhow::Result<Vec<(UnixNanos, String)>> {
        text.lines()
            .map(|line| {
                let row: Capture = serde_json::from_str(line)?;
                Ok((UnixNanos::from(row.ts_recv_ns), row.raw))
            })
            .collect()
    }

    fn spec(name: &str) -> anyhow::Result<TickSpec> {
        let (received, raw) = rows(include_str!("../test_data/all-instruments.jsonl"))?
            .into_iter()
            .next()
            .context("missing instruments fixture")?;
        instruments(raw.as_bytes(), received)?
            .into_iter()
            .find(|listing| listing.spec.id.symbol.as_str() == name)
            .map(|listing| listing.spec)
            .context("missing fixture instrument")
    }

    fn feed(raw: &str) -> anyhow::Result<(Stream, u64, u64, String)> {
        match frame(raw)? {
            Frame::Feed {
                stream,
                sequence,
                prev,
                feed,
                ..
            } => Ok((stream, sequence, prev, feed.to_owned())),
            _ => anyhow::bail!("not a feed frame"),
        }
    }

    #[test]
    fn instruments_map_tick_lot_and_funding_interval() -> anyhow::Result<()> {
        let (received, raw) = rows(include_str!("../test_data/all-instruments.jsonl"))?
            .into_iter()
            .next()
            .context("missing fixture")?;
        let listings = instruments(raw.as_bytes(), received)?;
        assert_eq!(listings.len(), 184);
        let btc = listings
            .iter()
            .find(|listing| listing.spec.id.to_string() == "BTC_USDT_Perp.GRVT")
            .context("missing BTC")?;
        let InstrumentAny::CryptoPerpetual(perp) = &btc.instrument else {
            anyhow::bail!("not a perpetual")
        };
        assert_eq!(perp.price_increment.to_string(), "0.1");
        assert_eq!(perp.size_increment.to_string(), "0.000000001");
        assert_eq!(
            perp.min_quantity.map(|q| q.to_string()).as_deref(),
            Some("0.001")
        );
        assert_eq!(perp.lot_size.to_string(), "0.001");
        assert_eq!(perp.settlement_currency.code.as_str(), "USDT");
        assert_eq!(
            perp.min_notional.map(|m| m.to_string()).as_deref(),
            Some("100.00000000 USDT")
        );
        assert_eq!(btc.spec.funding_minutes, Some(480));
        let ada = spec("ADA_USDT_Perp")?;
        assert_eq!(
            (ada.min_size.to_string(), ada.size.precision),
            ("1".to_owned(), 6)
        );
        Ok(())
    }

    #[test]
    fn startup_book_snapshot_then_deltas() -> anyhow::Result<()> {
        let spec = spec("SOL_USDT_Perp")?;
        let mut lines = rows(include_str!("../test_data/startup-book-SOL.jsonl"))?.into_iter();
        let (_, ack) = lines.next().context("missing ack")?;
        let Frame::Subscribed { result, .. } = frame(&ack)? else {
            anyhow::bail!("expected subscribe ack")
        };
        let (_, latest, snapshots) = result
            .anchors()?
            .into_iter()
            .find(|(sub, _, _)| *sub == "SOL_USDT_Perp@100")
            .context("SOL not acknowledged")?;
        assert_eq!(snapshots, 1);
        let (received, raw) = lines.next().context("missing snapshot")?;
        let (stream, sequence, prev, body) = feed(&raw)?;
        assert_eq!((stream, sequence, prev), (Stream::Book, 0, 0));
        let book: WireBook = serde_json::from_str(&body)?;
        let snapshot = book.snapshot(spec, latest, received)?;
        let clear = snapshot.deltas.first().context("missing clear")?;
        assert_eq!(clear.action, BookAction::Clear);
        assert_eq!(snapshot.deltas.len(), book.levels() + 1);
        assert!(snapshot.deltas.iter().all(|d| d.flags & F_SNAPSHOT != 0));
        let mut deletes = 0;
        let mut last = latest;
        for (received, raw) in lines {
            let (_, sequence, prev, body) = feed(&raw)?;
            assert_eq!(prev, last, "global sequence chain");
            assert!(sequence > last);
            last = sequence;
            let wire: WireBook = serde_json::from_str(&body)?;
            let batch = wire
                .update(spec, sequence, received)?
                .context("empty delta")?;
            assert_eq!(batch.ts_init, received);
            deletes += batch
                .deltas
                .iter()
                .filter(|d| d.action == BookAction::Delete)
                .count();
            assert_eq!(batch.deltas.last().map(|d| d.flags & F_LAST), Some(F_LAST));
        }
        assert!(deletes > 0, "fixture should include zero-size removals");
        Ok(())
    }

    #[test]
    fn trade_snapshot_and_live_trade_keep_ids_and_aggressor() -> anyhow::Result<()> {
        let spec = spec("ETH_USDT_Perp")?;
        let mut keys = Vec::new();
        for (received, raw) in rows(include_str!("../test_data/trade-ETH.jsonl"))? {
            let Ok((_, _, _, body)) = feed(&raw) else {
                continue;
            };
            let wire: WireTrade = serde_json::from_str(&body)?;
            let tick = wire.tick(spec, received)?;
            assert_eq!(tick.trade_id.as_str(), wire.trade_id);
            assert_eq!(tick.ts_init, received);
            assert!(tick.ts_event <= received);
            keys.push(wire.key()?);
        }
        assert!(keys.len() > 2);
        assert!(keys.windows(2).all(|pair| pair[0] < pair[1]));
        assert_eq!(trade_key("229668754-2")?, (229_668_754, 2));
        Ok(())
    }

    #[test]
    fn mini_ticker_merges_partial_deltas_into_quotes() -> anyhow::Result<()> {
        let spec = spec("BTC_USDT_Perp")?;
        let mut state = TopOfBook::default();
        let mut quotes = 0;
        let mut marks = 0;
        for (received, raw) in rows(include_str!("../test_data/mini-BTC.jsonl"))? {
            let Ok((_, sequence, _, body)) = feed(&raw) else {
                continue;
            };
            for data in state.apply(&body, sequence == 0, spec, |_| true, received)? {
                match data {
                    Data::Quote(quote) => {
                        assert!(quote.bid_price < quote.ask_price);
                        assert_eq!(quote.ts_init, received);
                        quotes += 1;
                    }
                    Data::MarkPrice(mark) => {
                        assert_eq!(mark.value.precision, 9);
                        assert_eq!(mark.ts_init, received);
                        marks += 1;
                    }
                    Data::IndexPrice(_) => {}
                    other => anyhow::bail!("unexpected {other:?}"),
                }
            }
        }
        assert!(quotes > 1 && marks > 1, "{quotes} quotes {marks} marks");
        Ok(())
    }

    #[test]
    fn ticker_funding_is_percent_with_interval_and_next_time() -> anyhow::Result<()> {
        let spec = spec("SOL_USDT_Perp")?;
        let mut state = Funding::default();
        let (received, raw) = rows(include_str!("../test_data/ticker-SOL.jsonl"))?
            .into_iter()
            .find(|(_, raw)| raw.contains("\"sequence_number\":\"0\""))
            .context("missing ticker snapshot")?;
        let (_, _, _, body) = feed(&raw)?;
        let update = state
            .apply(&body, true, spec, received)?
            .context("missing funding")?;
        assert_eq!(update.rate, Decimal::from_str_exact("0.0001")?);
        assert_eq!(update.interval, Some(480));
        assert!(update.next_funding_ns.is_some_and(|next| next > received));
        assert!(state.apply(&body, false, spec, received)?.is_none());
        Ok(())
    }

    #[test]
    fn errors_and_numeric_fields_are_tolerated() -> anyhow::Result<()> {
        assert!(frame(r#"{"code":3000,"message":"Instrument is invalid","status":400}"#).is_err());
        let wire: WireTicker = serde_json::from_str(
            r#"{"event_time":"1","funding_rate":0.0003,"best_bid_price":""}"#,
        )?;
        assert_eq!(wire.funding_rate, Some(Text("0.0003")));
        assert_eq!(wire.best_bid_price, Some(Text("")));
        assert_eq!(nonempty(wire.best_bid_price), None);
        Ok(())
    }

    #[test]
    fn fills_finer_than_min_size_keep_base_precision() -> anyhow::Result<()> {
        let spec = spec("BTC_USDT_Perp")?;
        let wire: WireTrade = serde_json::from_str(
            r#"{"event_time":"1795600000000000000","instrument":"BTC_USDT_Perp",
            "is_taker_buyer":false,"size":"0.000552948","price":"60383.0",
            "trade_id":"224714403-1"}"#,
        )?;
        let tick = wire.tick(spec, UnixNanos::from(1_795_600_000_000_000_001))?;
        assert_eq!(
            (tick.size.to_string(), tick.size.precision),
            ("0.000552948".to_owned(), 9)
        );
        assert!(
            serde_json::from_str::<WireTrade>(
                r#"{"event_time":"1","instrument":"BTC_USDT_Perp","is_taker_buyer":true,
                "size":"0.0000000001","price":"60383.0","trade_id":"1-1"}"#
            )?
            .tick(spec, UnixNanos::from(1))
            .is_err(),
            "a size beyond base_decimals must be rejected"
        );
        Ok(())
    }

    #[test]
    fn quote_only_subscriber_ignores_unrequested_reference_fields() -> anyhow::Result<()> {
        let spec = spec("BTC_USDT_Perp")?;
        let mut state = TopOfBook::default();
        let feed = r#"{"event_time":"1795600000000000000","instrument":"BTC_USDT_Perp",
            "best_bid_price":"100.0","best_bid_size":"1.0","best_ask_price":"100.1",
            "best_ask_size":"2.0","mark_price":"0.0000000001","index_price":"bad"}"#;
        let data = state.apply(
            feed,
            true,
            spec,
            |channel| channel == Channel::Quotes,
            UnixNanos::from(1),
        )?;
        assert!(matches!(data.as_slice(), [Data::Quote(_)]));
        assert!(
            state
                .apply(feed, true, spec, |_| true, UnixNanos::from(1))
                .is_err()
        );
        Ok(())
    }
}
