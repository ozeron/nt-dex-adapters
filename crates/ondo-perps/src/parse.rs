//! Pure decoders for Ondo perpetual metadata, ticks, and replacement L2 books.
//! BTC depth includes tenth-dollar prices despite its one-dollar order tick.
//! Keep the numeric tick and widen the instrument precision for exact replay.

use std::collections::{HashMap, HashSet};

use anyhow::Context;
use nautilus_core::{UnixNanos, datetime::iso8601_to_unix_nanos};
use nautilus_model::{
    data::{BookOrder, OrderBookDelta, OrderBookDeltas, QuoteTick, TradeTick},
    enums::{AggressorSide, BookAction, OrderSide, RecordFlag},
    identifiers::{InstrumentId, Symbol, TradeId},
    instruments::{CryptoPerpetual, InstrumentAny},
    types::{Currency, Price, Quantity},
};
use serde::Deserialize;
use serde_json::value::RawValue;

use crate::common::{instrument_id, price, size};

#[derive(Clone, Copy, Debug)]
pub struct TickSpec {
    pub id: InstrumentId,
    pub tick: Price,
    pub lot: Quantity,
}

impl From<&CryptoPerpetual> for TickSpec {
    fn from(value: &CryptoPerpetual) -> Self {
        Self {
            id: value.id,
            tick: value.price_increment,
            lot: value.size_increment,
        }
    }
}

#[derive(Debug, Deserialize)]
pub(crate) struct ApiResponse<T> {
    pub success: bool,
    pub result: Option<T>,
    pub error_code: Option<String>,
}

impl<T> ApiResponse<T> {
    pub(crate) fn payload(self) -> anyhow::Result<T> {
        anyhow::ensure!(
            self.success,
            "Ondo API rejected request: {:?}",
            self.error_code
        );
        self.result.context("Ondo API response has no result")
    }
}

#[derive(Debug, Deserialize)]
struct Pair<'a> {
    base: &'a str,
    quote: &'a str,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Market<'a> {
    #[serde(rename = "market")]
    symbol: &'a str,
    #[serde(borrow)]
    pair: Pair<'a>,
    base_increment: &'a str,
    quote_increment: &'a str,
    trading_state: &'a str,
    #[serde(default)]
    disabled: bool,
}

#[derive(Debug, Deserialize)]
struct Markets<'a> {
    #[serde(borrow)]
    perps: Perps<'a>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Perps<'a> {
    #[serde(borrow)]
    trading_pairs: Vec<Market<'a>>,
}

pub fn instruments(body: &[u8], received: UnixNanos) -> anyhow::Result<Vec<InstrumentAny>> {
    let data: ApiResponse<Markets<'_>> = serde_json::from_slice(body)?;
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for row in data.payload()?.perps.trading_pairs {
        if row.disabled || row.trading_state != "TRADING" || row.pair.quote != "USD" {
            continue;
        }
        let id = instrument_id(row.symbol)?;
        anyhow::ensure!(seen.insert(id), "duplicate Ondo listing: {id}");
        anyhow::ensure!(!row.pair.base.is_empty(), "missing Ondo base: {id}");
        let mut tick: Price = row.quote_increment.parse().map_err(anyhow::Error::msg)?;
        if row.symbol == "BTC-USD.P" && tick.precision == 0 {
            tick = Price::from_raw_checked(tick.raw(), 1)?;
        }
        let lot: Quantity = row.base_increment.parse().map_err(anyhow::Error::msg)?;
        let instrument = CryptoPerpetual::builder()
            .instrument_id(id)
            .raw_symbol(Symbol::new_checked(row.symbol)?)
            .base_currency(Currency::get_or_create_crypto(row.pair.base))
            .quote_currency(Currency::USD())
            .settlement_currency(Currency::USD())
            .is_inverse(false)
            .price_precision(tick.precision)
            .size_precision(lot.precision)
            .price_increment(tick)
            .size_increment(lot)
            .lot_size(lot)
            .ts_event(received)
            .ts_init(received)
            .build()
            .with_context(|| format!("invalid Ondo market {id}"))?;
        out.push(InstrumentAny::CryptoPerpetual(instrument));
    }
    anyhow::ensure!(!out.is_empty(), "Ondo returned no enabled USD perpetuals");
    Ok(out)
}

pub(crate) fn specs(instruments: &[InstrumentAny]) -> HashMap<String, TickSpec> {
    instruments
        .iter()
        .filter_map(|instrument| {
            let InstrumentAny::CryptoPerpetual(value) = instrument else {
                return None;
            };
            Some((value.raw_symbol.to_string(), TickSpec::from(value)))
        })
        .collect()
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(crate) enum Channel {
    #[serde(rename = "tradesPerps")]
    Trades,
    #[serde(rename = "topOfBooksPerps")]
    Quotes,
    #[serde(rename = "depthBooksPerps")]
    Depth,
    #[serde(other)]
    Other,
}

impl Channel {
    pub(crate) const fn wire(self) -> &'static str {
        match self {
            Self::Trades => "tradesPerps",
            Self::Quotes => "topOfBooksPerps",
            Self::Depth => "depthBooksPerps",
            Self::Other => "",
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum FrameKind {
    Update,
    Pong,
    Subscribed,
    Unsubscribed,
    Error,
    #[serde(other)]
    Other,
}

#[derive(Debug, Deserialize)]
pub(crate) struct Frame<'a> {
    #[serde(rename = "type")]
    pub kind: FrameKind,
    pub channel: Option<Channel>,
    #[serde(borrow)]
    pub data: Option<&'a RawValue>,
    pub msg: Option<&'a str>,
}

#[derive(Debug, Deserialize)]
pub struct WireTrade<'a> {
    pub market: &'a str,
    pub id: &'a str,
    pub price: &'a str,
    pub size: &'a str,
    pub time: &'a str,
    pub aggressor_side: &'a str,
}

impl WireTrade<'_> {
    pub fn tick(&self, spec: TickSpec, received: UnixNanos) -> anyhow::Result<TradeTick> {
        anyhow::ensure!(
            self.market == spec.id.symbol.as_str(),
            "wrong Ondo trade market: {}",
            self.market
        );
        let side = match self.aggressor_side {
            "buy" => AggressorSide::Buy,
            "sell" => AggressorSide::Sell,
            value => anyhow::bail!("invalid Ondo aggressor {value}"),
        };
        TradeTick::new_checked(
            spec.id,
            price(self.price, spec.tick)?,
            size(self.size, spec.lot)?,
            side,
            TradeId::new_checked(self.id)?,
            iso8601_to_unix_nanos(self.time)?,
            received,
        )
    }
}

#[derive(Debug, Deserialize)]
pub(crate) struct WireBook<'a> {
    pub market: &'a str,
    time: &'a str,
    #[serde(borrow)]
    bids: Vec<[&'a str; 2]>,
    #[serde(borrow)]
    asks: Vec<[&'a str; 2]>,
    #[serde(rename = "depthLevels")]
    grouping: Option<&'a str>,
}

fn depth_price(value: &str, precision: u8) -> anyhow::Result<Price> {
    let price: Price = value.parse().map_err(anyhow::Error::msg)?;
    anyhow::ensure!(price.raw() > 0, "nonpositive Ondo depth price {value}");
    Price::from_raw_checked(price.raw(), precision)
        .with_context(|| format!("Ondo depth price {value} exceeds precision {precision}"))
}

impl WireBook<'_> {
    pub(crate) fn snapshot_rows(&self) -> usize {
        self.bids
            .len()
            .saturating_add(self.asks.len())
            .saturating_add(1)
    }

    pub(crate) fn quote(
        &self,
        spec: TickSpec,
        received: UnixNanos,
    ) -> anyhow::Result<Option<QuoteTick>> {
        let (Some([bid, bid_size]), Some([ask, ask_size])) = (self.bids.first(), self.asks.first())
        else {
            return Ok(None);
        };
        let bid = price(bid, spec.tick)?;
        let ask = price(ask, spec.tick)?;
        anyhow::ensure!(bid < ask, "crossed Ondo top-of-book for {}", spec.id);
        Ok(Some(QuoteTick::new_checked(
            spec.id,
            bid,
            ask,
            size(bid_size, spec.lot)?,
            size(ask_size, spec.lot)?,
            iso8601_to_unix_nanos(self.time)?,
            received,
        )?))
    }

    pub(crate) fn snapshot(
        &self,
        spec: TickSpec,
        received: UnixNanos,
        limit: u16,
    ) -> anyhow::Result<OrderBookDeltas> {
        anyhow::ensure!(
            matches!(self.grouping, None | Some("0")),
            "expected ungrouped Ondo book"
        );
        anyhow::ensure!(
            limit == 0
                || (self.bids.len() <= usize::from(limit) && self.asks.len() <= usize::from(limit)),
            "Ondo depth exceeds {limit} levels per side"
        );
        let event = iso8601_to_unix_nanos(self.time)?;
        #[expect(clippy::as_conversions, reason = "fieldless enum to its u8 repr")]
        let flags = RecordFlag::F_SNAPSHOT as u8;
        #[expect(clippy::as_conversions, reason = "fieldless enum to its u8 repr")]
        let last = RecordFlag::F_LAST as u8;
        let mut deltas = Vec::with_capacity(self.snapshot_rows());
        let mut reset = OrderBookDelta::clear(spec.id, 0, event, received);
        reset.flags = flags;
        deltas.push(reset);
        if let (Some([bid, _]), Some([ask, _])) = (self.bids.first(), self.asks.first()) {
            anyhow::ensure!(
                depth_price(bid, spec.tick.precision)? < depth_price(ask, spec.tick.precision)?,
                "crossed Ondo depth for {}",
                spec.id
            );
        }
        for (side, levels) in [(OrderSide::Buy, &self.bids), (OrderSide::Sell, &self.asks)] {
            let mut previous = None;
            for [raw_price, raw_size] in levels {
                let px = depth_price(raw_price, spec.tick.precision)?;
                anyhow::ensure!(
                    previous.is_none_or(|old| if side == OrderSide::Buy {
                        px < old
                    } else {
                        px > old
                    }),
                    "unordered Ondo depth for {}",
                    spec.id
                );
                previous = Some(px);
                let order = BookOrder::new(side, px, size(raw_size, spec.lot)?, 0);
                deltas.push(OrderBookDelta::new_checked(
                    spec.id,
                    BookAction::Add,
                    order,
                    flags,
                    0,
                    event,
                    received,
                )?);
            }
        }
        if let Some(delta) = deltas.last_mut() {
            delta.flags |= last;
        }
        OrderBookDeltas::new_checked(spec.id, deltas)
    }
}
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Cursor {
    next_cursor: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Page<'a> {
    success: bool,
    #[serde(borrow)]
    result: Option<Vec<WireTrade<'a>>>,
    #[serde(rename = "pageInfo")]
    pagination: Option<Cursor>,
}

pub fn rest_trades(
    body: &[u8],
    spec: TickSpec,
    received: UnixNanos,
) -> anyhow::Result<(Vec<TradeTick>, Option<String>)> {
    let page: Page<'_> = serde_json::from_slice(body)?;
    anyhow::ensure!(page.success, "Ondo rejected the public trades request");
    let rows = page.result.context("Ondo trades response has no result")?;
    let ticks = rows
        .iter()
        .map(|row| row.tick(spec, received))
        .collect::<anyhow::Result<_>>()?;
    let next = page
        .pagination
        .and_then(|value| value.next_cursor)
        .filter(|value| !value.is_empty());
    Ok((ticks, next))
}

#[cfg(test)]
mod tests {
    use nautilus_model::{enums::BookType, instruments::Instrument, orderbook::OrderBook};
    use serde_json::Value;

    use super::*;

    const MARKETS: &str = include_str!("../test_data/markets.jsonl");
    const EDGES: &str = include_str!("../test_data/live-edge-cases.jsonl");
    const BTC_DEPTH: &str = include_str!("../test_data/btc-full-depth.jsonl");

    fn metadata() -> anyhow::Result<Vec<InstrumentAny>> {
        let row: Value = serde_json::from_str(MARKETS.lines().next().context("market fixture")?)?;
        instruments(
            row.get("raw")
                .context("missing fixture raw")?
                .as_str()
                .context("market body")?
                .as_bytes(),
            row.get("ts_recv_ns")
                .context("missing fixture ts_recv_ns")?
                .as_u64()
                .context("market receipt")?
                .into(),
        )
    }

    #[test]
    fn instruments_keep_ondo_identity_and_exact_increments() -> anyhow::Result<()> {
        let instruments = metadata()?;
        assert_eq!(instruments.len(), 84);
        for (symbol, tick, lot) in [
            ("US500-USD.P", "0.01", "0.001"),
            ("BTC-USD.P", "1.0", "0.0001"),
            ("NVDA-USD.P", "0.01", "0.01"),
        ] {
            let instrument = instruments
                .iter()
                .find(|value| value.raw_symbol().as_str() == symbol)
                .context("expected fixture instrument")?;
            assert_eq!(instrument.id(), instrument_id(symbol)?);
            assert_eq!(instrument.price_increment().to_string(), tick);
            assert_eq!(instrument.size_increment().to_string(), lot);
        }
        Ok(())
    }

    #[test]
    fn full_btc_depth_preserves_fractional_level_at_the_venue_tick() -> anyhow::Result<()> {
        let ids = specs(&metadata()?);
        let spec = *ids.get("BTC-USD.P").context("BTC specification")?;
        let row: Value = serde_json::from_str(BTC_DEPTH)?;
        let received: UnixNanos = row["ts_recv_ns"].as_u64().context("receipt")?.into();
        let frame: Frame<'_> = serde_json::from_str(row["raw"].as_str().context("frame")?)?;
        let [snapshot]: [WireBook<'_>; 1] =
            serde_json::from_str(frame.data.context("payload")?.get())?;

        let book = snapshot.snapshot(spec, received, 0)?;
        assert_eq!(book.deltas.len(), 197);
        assert_eq!(spec.tick, "1".parse::<Price>().map_err(anyhow::Error::msg)?);
        let odd_price: Price = "51521.1".parse().map_err(anyhow::Error::msg)?;
        let order = &book
            .deltas
            .iter()
            .find(|delta| delta.order.price == odd_price)
            .context("original fractional BTC level")?
            .order;
        assert_eq!(order.side, Some(OrderSide::Buy));
        assert_eq!(order.price.precision, spec.tick.precision);
        assert_eq!(order.size.to_string(), "0.0001");
        Ok(())
    }

    #[test]
    fn snapshot_retires_omitted_levels_and_trade_preserves_skewed_receipt() -> anyhow::Result<()> {
        let ids = specs(&metadata()?);
        let spec = *ids.get("US500-USD.P").context("US500 specification")?;
        let mut book = OrderBook::new(spec.id, BookType::L2_MBP);
        let mut short_sides = Vec::new();
        let mut clock_ahead = false;
        for line in EDGES.lines() {
            let row: Value = serde_json::from_str(line)?;
            if row.get("kind").and_then(Value::as_str) != Some("ws") {
                continue;
            }
            let received: UnixNanos = row
                .get("ts_recv_ns")
                .context("missing fixture ts_recv_ns")?
                .as_u64()
                .context("receipt")?
                .into();
            let frame: Frame<'_> = serde_json::from_str(
                row.get("raw")
                    .context("missing fixture raw")?
                    .as_str()
                    .context("frame")?,
            )?;
            let body = frame.data.context("payload")?.get();
            match frame.channel {
                Some(Channel::Depth) => {
                    for snapshot in serde_json::from_str::<Vec<WireBook<'_>>>(body)? {
                        let levels = snapshot.bids.len();
                        let batch = snapshot.snapshot(spec, received, 10)?;
                        assert_eq!(
                            batch.deltas.first().context("snapshot clear")?.action,
                            BookAction::Clear
                        );
                        book.apply_deltas(&batch)?;
                        assert_eq!(book.bids(None).count(), levels);
                        assert!(book.best_bid_price() < book.best_ask_price());
                        if levels < 10 {
                            short_sides.push(levels);
                        }
                        assert_eq!(batch.ts_init, received);
                    }
                }
                Some(Channel::Trades) => {
                    for event in serde_json::from_str::<Vec<WireTrade<'_>>>(body)? {
                        let tick = event.tick(spec, received)?;
                        clock_ahead |= tick.ts_event > tick.ts_init;
                        assert_eq!(tick.ts_init, received);
                    }
                }
                _ => {}
            }
        }
        assert_eq!(short_sides, [9, 8]);
        assert!(clock_ahead);
        Ok(())
    }
}
