//! Pure QFEX reference data, trade and pulsed book decoders.
//! `lot_size` is the published order lot. `size_increment` is the step sizes arrive in, declared
//! once for the venue as `SIZE_INCREMENT` (8 decimals). QFEX prints fills finer than the lot:
//! IBIT-USD (0.01 lot) printed 28.399 on 2026-11-29 (`test_data/trade-IBIT-off-lot.jsonl`), and
//! liquidations leave fractional positions that print as 5.696484 or 0.00041497
//! (`test_data/trade-sub-lot.jsonl`). The public 1-minute taker volume confirms those sizes. A
//! size finer than 8 decimals is still quarantined, never rounded.
use std::collections::{HashMap, HashSet};

use anyhow::Context;
use nautilus_core::{UnixNanos, datetime::iso8601_to_unix_nanos};
use nautilus_model::{
    data::{
        BookOrder, Data, FundingRateUpdate, IndexPriceUpdate, MarkPriceUpdate, OrderBookDelta,
        OrderBookDeltas, QuoteTick, TradeTick,
    },
    enums::{AggressorSide, BookAction, OrderSide, RecordFlag},
    identifiers::{InstrumentId, Symbol, TradeId},
    instruments::{CryptoPerpetual, InstrumentAny},
    types::{Currency, Price, Quantity, fixed::FIXED_PRECISION},
};
use rust_decimal::Decimal;
use serde::Deserialize;

use crate::common::{book_price, instrument_id, price, size};

const SIZE_INCREMENT: &str = "0.00000001";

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
struct Market<'a> {
    symbol: &'a str,
    base_asset: &'a str,
    quote_asset: &'a str,
    margin_asset: &'a str,
    tick_size: &'a str,
    lot_size: &'a str,
    status: &'a str,
    min_quantity: &'a str,
    max_quantity: &'a str,
}
#[derive(Debug, Deserialize)]
struct Markets<'a> {
    #[serde(borrow)]
    data: Vec<Market<'a>>,
}
pub fn instruments(body: &[u8], received: UnixNanos) -> anyhow::Result<Vec<InstrumentAny>> {
    let data: Markets<'_> = serde_json::from_slice(body)?;
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for row in data.data {
        if row.status != "ACTIVE" {
            continue;
        }
        let id = instrument_id(row.symbol)?;
        anyhow::ensure!(seen.insert(id), "duplicate Qfex listing: {id}");
        anyhow::ensure!(!row.base_asset.is_empty(), "missing Qfex base: {id}");
        let tick: Price = row.tick_size.parse().map_err(anyhow::Error::msg)?;
        let lot: Quantity = row.lot_size.parse().map_err(anyhow::Error::msg)?;
        let increment = size_increment(row.symbol, lot)?;
        anyhow::ensure!(
            row.symbol.rsplit_once('-') == Some((row.base_asset, row.quote_asset)),
            "QFEX symbol and currency pair differ for {id}"
        );
        let quote = Currency::try_from_str(row.quote_asset)
            .with_context(|| format!("unknown QFEX quote currency {}", row.quote_asset))?;
        let settlement = Currency::try_from_str(row.margin_asset)
            .with_context(|| format!("unknown QFEX margin currency {}", row.margin_asset))?;
        let instrument = CryptoPerpetual::builder()
            .instrument_id(id)
            .raw_symbol(Symbol::new_checked(row.symbol)?)
            .base_currency(Currency::get_or_create_crypto(row.base_asset))
            .quote_currency(quote)
            .settlement_currency(settlement)
            .is_inverse(false)
            .price_precision(tick.precision)
            .size_precision(increment.precision)
            .price_increment(tick)
            .size_increment(increment)
            .lot_size(lot)
            .min_quantity(row.min_quantity.parse().map_err(anyhow::Error::msg)?)
            .max_quantity(row.max_quantity.parse().map_err(anyhow::Error::msg)?)
            .ts_event(received)
            .ts_init(received)
            .build()
            .with_context(|| format!("invalid Qfex market {id}"))?;
        out.push(InstrumentAny::CryptoPerpetual(instrument));
    }
    anyhow::ensure!(!out.is_empty(), "Qfex returned no active perpetuals");
    Ok(out)
}

fn size_increment(symbol: &str, lot: Quantity) -> anyhow::Result<Quantity> {
    let increment: Quantity = SIZE_INCREMENT.parse().map_err(anyhow::Error::msg)?;
    anyhow::ensure!(
        lot.as_decimal()
            .checked_rem(increment.as_decimal())
            .is_some_and(|remainder| remainder.is_zero()),
        "declared QFEX size increment {increment} for {symbol} does not divide its lot {lot}"
    );
    Ok(increment)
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

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(crate) enum Channel {
    Trades,
    Quotes,
    Depth,
    Mark,
    Index,
    Funding,
}

impl Channel {
    pub(crate) const fn wire(self) -> &'static str {
        match self {
            Self::Quotes => "bbo",
            Self::Trades => "trade",
            Self::Depth => "level2",
            Self::Mark => "mark_price",
            Self::Index => "underlier",
            Self::Funding => "funding",
        }
    }

    pub(crate) fn from_wire(value: &str) -> Option<Self> {
        [
            Self::Quotes,
            Self::Trades,
            Self::Depth,
            Self::Mark,
            Self::Index,
            Self::Funding,
        ]
        .into_iter()
        .find(|kind| kind.wire() == value)
    }

    pub(crate) const fn checks_pulses(self) -> bool {
        matches!(self, Self::Depth | Self::Quotes)
    }
}

#[derive(Deserialize)]
pub(crate) struct ReferencePrice<'a> {
    price: &'a str,
    time: &'a str,
}

impl ReferencePrice<'_> {
    pub(crate) fn update(
        &self,
        id: InstrumentId,
        channel: Channel,
        received: UnixNanos,
    ) -> anyhow::Result<Data> {
        let value = Decimal::from_str_exact(self.price)?;
        anyhow::ensure!(
            value > Decimal::ZERO && value.normalize().scale() <= u32::from(FIXED_PRECISION),
            "unrepresentable QFEX reference price {}",
            self.price
        );
        let price = Price::from_decimal_dp(value, FIXED_PRECISION)?;
        let event = iso8601_to_unix_nanos(self.time)?;
        match channel {
            Channel::Mark => Ok(Data::MarkPrice(MarkPriceUpdate::new(
                id, price, event, received,
            ))),
            Channel::Index => Ok(Data::IndexPrice(IndexPriceUpdate::new(
                id, price, event, received,
            ))),
            _ => anyhow::bail!("invalid QFEX reference price channel"),
        }
    }
}

#[derive(Deserialize)]
pub(crate) struct WireFunding<'a> {
    funding_rate: &'a str,
    time: &'a str,
}

impl WireFunding<'_> {
    pub(crate) fn update(
        &self,
        id: InstrumentId,
        received: UnixNanos,
    ) -> anyhow::Result<FundingRateUpdate> {
        let event = iso8601_to_unix_nanos(self.time)?;
        Ok(FundingRateUpdate::new(
            id,
            Decimal::from_str_exact(self.funding_rate)?,
            Some(60),
            None,
            event,
            received,
        ))
    }
}

#[derive(Debug, Deserialize)]
pub struct WireTrade<'a> {
    pub symbol: &'a str,
    pub trade_id: &'a str,
    pub price: &'a str,
    pub size: &'a str,
    pub time: &'a str,
    pub side: &'a str,
    pub execution_type: &'a str,
}

impl WireTrade<'_> {
    pub fn tick(&self, spec: TickSpec, received: UnixNanos) -> anyhow::Result<TradeTick> {
        anyhow::ensure!(
            self.symbol == spec.id.symbol.as_str(),
            "wrong Qfex trade market: {}",
            self.symbol
        );
        anyhow::ensure!(
            matches!(self.execution_type, "NEW" | "LIQUIDATION"),
            "unsupported QFEX execution {}",
            self.execution_type
        );
        let side = match self.side {
            "BUY" => AggressorSide::Buy,
            "SELL" => AggressorSide::Sell,
            value => anyhow::bail!("invalid Qfex aggressor {value}"),
        };
        TradeTick::new_checked(
            spec.id,
            price(self.price, spec.tick)?,
            size(self.size, spec.lot)?,
            side,
            TradeId::new_checked(self.trade_id)?,
            iso8601_to_unix_nanos(self.time)?,
            received,
        )
    }
}

#[derive(Debug, Deserialize)]
pub(crate) struct WireBook<'a> {
    pub symbol: &'a str,
    time: &'a str,
    #[serde(borrow)]
    #[serde(rename = "bid")]
    bids: Vec<[&'a str; 2]>,
    #[serde(borrow)]
    #[serde(rename = "ask")]
    asks: Vec<[&'a str; 2]>,
    sequence: u64,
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
        anyhow::ensure!(
            self.bids.len() <= 1 && self.asks.len() <= 1,
            "unexpected QFEX BBO depth"
        );
        let (Some([bid, bid_size]), Some([ask, ask_size])) = (self.bids.first(), self.asks.first())
        else {
            return Ok(None);
        };
        let bid = price(bid, spec.tick)?;
        let ask = price(ask, spec.tick)?;
        anyhow::ensure!(bid < ask, "crossed Qfex top-of-book for {}", spec.id);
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
            self.symbol == spec.id.symbol.as_str()
                && self.bids.len() <= 20
                && self.asks.len() <= 20,
            "invalid QFEX book envelope"
        );
        let event = iso8601_to_unix_nanos(self.time)?;
        #[expect(clippy::as_conversions, reason = "fieldless enum to its u8 repr")]
        let flags = RecordFlag::F_SNAPSHOT as u8;
        #[expect(clippy::as_conversions, reason = "fieldless enum to its u8 repr")]
        let last = RecordFlag::F_LAST as u8;
        let mut deltas = Vec::with_capacity(self.snapshot_rows());
        let mut reset = OrderBookDelta::clear(spec.id, self.sequence, event, received);
        reset.flags = flags;
        deltas.push(reset);
        if let (Some([bid, _]), Some([ask, _])) = (self.bids.first(), self.asks.first()) {
            anyhow::ensure!(
                book_price(bid, spec.tick)? < book_price(ask, spec.tick)?,
                "crossed Qfex depth for {}",
                spec.id
            );
        }
        for (side, levels) in [(OrderSide::Buy, &self.bids), (OrderSide::Sell, &self.asks)] {
            let mut previous = None;
            for [raw_price, raw_size] in levels.iter().take(usize::from(limit)) {
                let px = book_price(raw_price, spec.tick)?;
                anyhow::ensure!(
                    previous.is_none_or(|old| if side == OrderSide::Buy {
                        px < old
                    } else {
                        px > old
                    }),
                    "unordered Qfex depth for {}",
                    spec.id
                );
                previous = Some(px);
                let order = BookOrder::new(side, px, size(raw_size, spec.lot)?, 0);
                deltas.push(OrderBookDelta::new_checked(
                    spec.id,
                    BookAction::Add,
                    order,
                    flags,
                    self.sequence,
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

#[cfg(test)]
mod tests {
    use super::*;
    use serde::Deserialize;

    #[derive(Deserialize)]
    struct Capture {
        ts_recv_ns: UnixNanos,
        raw: String,
    }

    fn fixture_spec(metadata: &str) -> anyhow::Result<TickSpec> {
        let row: Capture = serde_json::from_str(metadata)?;
        let definitions = instruments(row.raw.as_bytes(), row.ts_recv_ns)?;
        specs(&definitions)
            .into_values()
            .next()
            .context("missing captured definition")
    }

    #[test]
    fn captured_book_restarts_from_clear() -> anyhow::Result<()> {
        let spec = fixture_spec(include_str!("../test_data/refdata.jsonl"))?;
        for frame in [
            include_str!("../test_data/startup-level2.jsonl"),
            include_str!("../test_data/reconnect-level2.jsonl"),
        ] {
            let row: Capture = serde_json::from_str(frame)?;
            let book: WireBook = serde_json::from_str(&row.raw)?;
            let batch = book.snapshot(spec, row.ts_recv_ns, 20)?;
            let first = batch.deltas.first().context("missing clear")?;
            assert_eq!(first.action, BookAction::Clear);
            assert_eq!(first.sequence, book.sequence);
            assert_eq!(batch.ts_init, row.ts_recv_ns);
            assert_eq!(batch.deltas.len(), book.bids.len() + book.asks.len() + 1);
        }
        Ok(())
    }

    #[test]
    fn native_mds_preserves_prices_implied_rates_and_clocks() -> anyhow::Result<()> {
        let spec = fixture_spec(include_str!("../test_data/refdata-US500-USD.jsonl"))?;
        for line in include_str!("../test_data/mds-prices.jsonl").lines() {
            let row: Capture = serde_json::from_str(line)?;
            let value: serde_json::Value = serde_json::from_str(&row.raw)?;
            let event = iso8601_to_unix_nanos(
                value
                    .get("time")
                    .and_then(serde_json::Value::as_str)
                    .context("missing fixture time")?,
            )?;
            match value.get("type").and_then(serde_json::Value::as_str) {
                Some("bbo") => {
                    let book: WireBook = serde_json::from_str(&row.raw)?;
                    let quote = book
                        .quote(spec, row.ts_recv_ns)?
                        .context("missing two-sided BBO")?;
                    assert_eq!(quote.bid_price.to_string(), "7283.5");
                    assert_eq!(quote.ask_price.to_string(), "7283.6");
                    assert_eq!(quote.bid_size.to_string(), "0.39100000");
                    assert_eq!(quote.ask_size.to_string(), "2.14400000");
                    assert_eq!(quote.ts_init, row.ts_recv_ns);
                    assert_eq!(quote.ts_event, event);
                }
                Some(kind @ ("mark_price" | "underlier")) => {
                    let frame: ReferencePrice = serde_json::from_str(&row.raw)?;
                    let data = frame.update(
                        spec.id,
                        Channel::from_wire(kind).context("fixture channel")?,
                        row.ts_recv_ns,
                    )?;
                    let (price, ts, init) = match data {
                        Data::MarkPrice(mark) if kind == "mark_price" => {
                            (mark.value, mark.ts_event, mark.ts_init)
                        }
                        Data::IndexPrice(index) if kind == "underlier" => {
                            (index.value, index.ts_event, index.ts_init)
                        }
                        _ => anyhow::bail!("unexpected price type"),
                    };
                    assert_eq!(price.as_decimal(), Decimal::from_str_exact(frame.price)?);
                    assert_eq!((ts, init), (event, row.ts_recv_ns));
                }
                Some("funding") => {
                    let frame: WireFunding = serde_json::from_str(&row.raw)?;
                    let rate = frame.update(spec.id, row.ts_recv_ns)?;
                    assert_eq!(rate.interval, Some(60));
                    assert_eq!(rate.rate, Decimal::ZERO);
                    assert_eq!((rate.ts_event, rate.ts_init), (event, row.ts_recv_ns));
                    assert_eq!(rate.next_funding_ns, None);
                }
                _ => anyhow::bail!("unexpected captured channel"),
            }
        }
        Ok(())
    }

    #[test]
    fn captured_trade_preserves_execution_id() -> anyhow::Result<()> {
        let spec = fixture_spec(include_str!("../test_data/refdata-US500-USD.jsonl"))?;
        let row: Capture = serde_json::from_str(include_str!("../test_data/trade.jsonl"))?;
        let mut trade: WireTrade = serde_json::from_str(&row.raw)?;
        let original = trade.tick(spec, row.ts_recv_ns)?;
        trade.execution_type = "LIQUIDATION";
        let tick = trade.tick(spec, row.ts_recv_ns)?;
        assert_eq!(tick, original);
        assert_eq!(tick.trade_id.as_str(), trade.trade_id);
        assert_eq!(tick.aggressor_side, AggressorSide::Buy);
        assert_eq!(tick.ts_init, row.ts_recv_ns);
        Ok(())
    }

    #[test]
    fn ibit_trade_finer_than_published_lot_keeps_exact_size() -> anyhow::Result<()> {
        let row: Capture =
            serde_json::from_str(include_str!("../test_data/refdata-IBIT-USD.jsonl"))?;
        let defs = instruments(row.raw.as_bytes(), row.ts_recv_ns)?;
        let Some(InstrumentAny::CryptoPerpetual(def)) = defs.first() else {
            anyhow::bail!("missing contract")
        };
        assert_eq!(def.lot_size.to_string(), "0.01");
        assert_eq!(def.size_increment.to_string(), "0.00000001");
        let spec = TickSpec::from(def);
        let row: Capture =
            serde_json::from_str(include_str!("../test_data/trade-IBIT-off-lot.jsonl"))?;
        let trade: WireTrade = serde_json::from_str(&row.raw)?;
        let tick = trade.tick(spec, row.ts_recv_ns)?;
        assert_eq!(tick.size.as_decimal().normalize().to_string(), "28.399");
        assert_eq!(tick.size.precision, def.size_precision);
        Ok(())
    }

    #[test]
    fn zero_price_bid_keeps_the_whole_book() -> anyhow::Result<()> {
        let spec = fixture_spec(include_str!("../test_data/refdata.jsonl"))?;
        let row: Capture =
            serde_json::from_str(include_str!("../test_data/level2-AAPL-zero-bid.jsonl"))?;
        let book: WireBook = serde_json::from_str(&row.raw)?;
        let batch = book.snapshot(spec, row.ts_recv_ns, 20)?;
        assert_eq!(batch.deltas.len(), book.bids.len() + book.asks.len() + 1);
        let bids: Vec<_> = batch
            .deltas
            .iter()
            .filter(|delta| delta.order.side == Some(OrderSide::Buy))
            .collect();
        let best = bids.first().context("missing bid")?;
        assert_eq!(best.order.price.to_string(), "359.24");
        let zero = bids.last().context("missing bid")?;
        assert!(zero.order.price.is_zero());
        assert_eq!(zero.order.price.precision, spec.tick.precision);
        assert_eq!(
            zero.order.size.as_decimal().normalize().to_string(),
            "36.05"
        );
        assert!(
            price("0", spec.tick).is_err(),
            "trades and quotes still need a positive price"
        );
        assert!(book_price("-0.01", spec.tick).is_err());
        Ok(())
    }

    #[test]
    fn sub_lot_liquidation_fills_keep_exact_size() -> anyhow::Result<()> {
        let row: Capture = serde_json::from_str(include_str!("../test_data/refdata.jsonl"))?;
        let defs = instruments(row.raw.as_bytes(), row.ts_recv_ns)?;
        let Some(InstrumentAny::CryptoPerpetual(def)) = defs.first() else {
            anyhow::bail!("missing contract")
        };
        assert_eq!(def.lot_size.to_string(), "0.001");
        assert_eq!(def.size_increment.to_string(), "0.00000001");
        let mut sizes = Vec::new();
        for line in include_str!("../test_data/trade-sub-lot.jsonl").lines() {
            let row: Capture = serde_json::from_str(line)?;
            let trade: WireTrade = serde_json::from_str(&row.raw)?;
            let spec = TickSpec {
                id: instrument_id(trade.symbol)?,
                ..TickSpec::from(def)
            };
            let tick = trade.tick(spec, row.ts_recv_ns)?;
            assert_eq!(tick.size.precision, 8);
            sizes.push(tick.size.as_decimal().normalize().to_string());
        }
        assert_eq!(sizes, ["5.696484", "0.000516", "0.000544", "0.00041497"]);
        let spec = TickSpec::from(def);
        assert!(
            size("0.000000001", spec.lot).is_err(),
            "9 decimals is quarantined"
        );
        Ok(())
    }

    #[test]
    fn foreign_quote_keeps_margin_currency() -> anyhow::Result<()> {
        let row: Capture =
            serde_json::from_str(include_str!("../test_data/refdata-SKHYNIX-KRW.jsonl"))?;
        let defs = instruments(row.raw.as_bytes(), row.ts_recv_ns)?;
        let Some(InstrumentAny::CryptoPerpetual(def)) = defs.first() else {
            anyhow::bail!("missing contract")
        };
        assert_eq!(def.quote_currency.code.as_str(), "KRW");
        assert_eq!(def.settlement_currency.code.as_str(), "USDC");
        Ok(())
    }
}
