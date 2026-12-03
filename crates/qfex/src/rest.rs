//! Pure decoders for QFEX public REST order books, closed candles and historical hourly rates.

use anyhow::Context;
use nautilus_core::{UnixNanos, datetime::iso8601_to_unix_nanos};
use nautilus_model::{
    data::{Bar, BarType, BookOrder, FundingRateUpdate},
    enums::{BarAggregation, BookType, OrderSide, PriceType},
    orderbook::OrderBook,
    types::Quantity,
};
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::value::RawValue;

use crate::{
    common::{book_price, price, size},
    parse::TickSpec,
};

pub(crate) const MINUTE: u64 = 60_000_000_000;
pub(crate) const HOUR: u64 = 3_600_000_000_000;

pub(crate) fn bar_interval(bar_type: BarType) -> anyhow::Result<(&'static str, u64)> {
    let spec = bar_type.spec();
    anyhow::ensure!(
        bar_type.is_externally_aggregated()
            && !bar_type.is_composite()
            && spec.price_type == PriceType::Last,
        "QFEX candles require standard external LAST bars"
    );
    let resolution = match (spec.aggregation, spec.step.get()) {
        (BarAggregation::Minute, 1) => ("1MIN", MINUTE),
        (BarAggregation::Minute, 5) => ("5MINS", 5 * MINUTE),
        (BarAggregation::Minute, 15) => ("15MINS", 15 * MINUTE),
        (BarAggregation::Minute, 30) => ("30MINS", 30 * MINUTE),
        (BarAggregation::Hour, 1) => ("1HOUR", HOUR),
        (BarAggregation::Hour, 4) => ("4HOURS", 4 * HOUR),
        (BarAggregation::Day, 1) => ("1DAY", 24 * HOUR),
        (BarAggregation::Week, 1) => ("1WEEK", 168 * HOUR),
        _ => anyhow::bail!("unsupported QFEX candle interval {bar_type}"),
    };
    Ok(resolution)
}

#[derive(Deserialize)]
struct Book<'a> {
    ticker_id: &'a str,
    timestamp: u64,
    #[serde(borrow, deserialize_with = "Option::deserialize")]
    bids: Option<Vec<[&'a str; 2]>>,
    #[serde(borrow, deserialize_with = "Option::deserialize")]
    asks: Option<Vec<[&'a str; 2]>>,
}

pub(crate) fn book(body: &[u8], spec: TickSpec, depth: Option<usize>) -> anyhow::Result<OrderBook> {
    let row: Book = serde_json::from_slice(body)?;
    anyhow::ensure!(
        row.ticker_id == spec.id.symbol.as_str(),
        "wrong QFEX REST book ticker"
    );
    let event = UnixNanos::from(
        row.timestamp
            .checked_mul(1_000_000)
            .context("invalid QFEX REST book timestamp")?,
    );
    let mut book = OrderBook::new(spec.id, BookType::L2_MBP);
    book.clear(0, event);
    for (side, levels) in [(OrderSide::Buy, row.bids), (OrderSide::Sell, row.asks)] {
        let mut previous = None;
        let mut count = 0usize;
        for [raw_price, raw_size] in levels.into_iter().flatten() {
            if Decimal::from_str_exact(raw_size)?.is_zero() {
                continue;
            }
            let px = book_price(raw_price, spec.tick)?;
            anyhow::ensure!(
                previous.is_none_or(|old| if side == OrderSide::Buy {
                    px < old
                } else {
                    px > old
                }),
                "unordered QFEX REST book"
            );
            previous = Some(px);
            let order = BookOrder::new(side, px, size(raw_size, spec.lot)?, 0);
            book.add(order, 0, 0, event);
            count = count.saturating_add(1);
            if depth == Some(count) {
                break;
            }
        }
    }
    anyhow::ensure!(
        !matches!((book.best_bid_price(),book.best_ask_price()), (Some(bid),Some(ask)) if bid>=ask),
        "crossed QFEX REST book"
    );
    Ok(book)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Candle<'a> {
    ticker: &'a str,
    resolution: &'a str,
    started_at: &'a str,
    open: &'a str,
    high: &'a str,
    low: &'a str,
    close: &'a str,
    base_token_volume: &'a str,
}

#[derive(Deserialize)]
struct Candles<'a> {
    #[serde(borrow, deserialize_with = "Option::deserialize")]
    candles: Option<Vec<Candle<'a>>>,
}

pub(crate) fn candles(
    body: &[u8],
    spec: TickSpec,
    kind: BarType,
    received: UnixNanos,
) -> anyhow::Result<Vec<Bar>> {
    let (resolution, interval) = bar_interval(kind)?;
    let data: Candles = serde_json::from_slice(body)?;
    let mut rows = Vec::new();
    for row in data.candles.into_iter().flatten() {
        anyhow::ensure!(
            row.ticker == spec.id.symbol.as_str() && row.resolution == resolution,
            "wrong QFEX REST candle ticker or resolution"
        );
        let close = iso8601_to_unix_nanos(row.started_at)?
            .as_u64()
            .checked_add(interval)
            .context("QFEX candle close overflow")?;
        if close > received.as_u64() {
            continue;
        }
        let volume = Decimal::from_str_exact(row.base_token_volume)?;
        let volume = if volume.is_zero() {
            Quantity::from_raw_checked(0, spec.lot.precision)?
        } else {
            size(row.base_token_volume, spec.lot)?
        };
        rows.push(Bar::new_checked(
            kind,
            price(row.open, spec.tick)?,
            price(row.high, spec.tick)?,
            price(row.low, spec.tick)?,
            price(row.close, spec.tick)?,
            volume,
            close.into(),
            received,
        )?);
    }
    Ok(rows)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct HourlyPoint<'a> {
    symbol: &'a str,
    interval_minutes: u16,
    window_start: &'a str,
    #[serde(borrow, deserialize_with = "Option::deserialize")]
    rate: Option<&'a RawValue>,
}
#[derive(Deserialize)]
struct Rates<'a> {
    #[serde(borrow, deserialize_with = "Option::deserialize")]
    data: Option<Vec<HourlyPoint<'a>>>,
    count: usize,
}

pub(crate) fn rates(
    body: &[u8],
    spec: TickSpec,
    received: UnixNanos,
) -> anyhow::Result<Vec<FundingRateUpdate>> {
    let data: Rates = serde_json::from_slice(body)?;
    let points = data.data.unwrap_or_default();
    anyhow::ensure!(
        points.len() == data.count,
        "incomplete QFEX funding response"
    );
    let mut rows = Vec::new();
    for point in points {
        anyhow::ensure!(
            point.symbol == spec.id.symbol.as_str() && point.interval_minutes == 60,
            "wrong funding symbol or bucket width"
        );
        if let Some(rate) = point.rate {
            let value = Decimal::from_str_exact(rate.get())
                .or_else(|_| Decimal::from_scientific(rate.get()))?;
            rows.push(FundingRateUpdate::new(
                spec.id,
                value,
                Some(60),
                None,
                iso8601_to_unix_nanos(point.window_start)?,
                received,
            ));
        }
    }
    Ok(rows)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Deserialize)]
    struct Fixture {
        raw: String,
        ts_recv_ns: UnixNanos,
    }

    fn spec() -> anyhow::Result<TickSpec> {
        Ok(TickSpec {
            id: crate::instrument_id("US500-USD")?,
            tick: "0.1".parse().map_err(anyhow::Error::msg)?,
            lot: "0.001".parse().map_err(anyhow::Error::msg)?,
        })
    }

    #[test]
    fn captured_rest_book_preserves_displayed_depth() -> anyhow::Result<()> {
        let fixture: Fixture = serde_json::from_str(include_str!("../test_data/rest-book.jsonl"))?;
        let raw: Book = serde_json::from_str(&fixture.raw)?;
        let book = book(fixture.raw.as_bytes(), spec()?, None)?;
        for (levels, map) in [
            (raw.bids, book.bids_as_map(None)),
            (raw.asks, book.asks_as_map(None)),
        ] {
            let mut count = 0;
            for [px, qty] in levels.into_iter().flatten() {
                let qty = Decimal::from_str_exact(qty)?;
                if qty.is_zero() {
                    continue;
                }
                count += 1;
                assert_eq!(map.get(&Decimal::from_str_exact(px)?), Some(&qty));
            }
            assert_eq!(map.len(), count);
        }
        let limited = super::book(fixture.raw.as_bytes(), spec()?, Some(3))?;
        assert_eq!(limited.bids(None).count(), 3);
        assert_eq!(limited.asks(None).count(), 3);
        Ok(())
    }

    #[test]
    fn captured_closed_bars_and_hourly_rates() -> anyhow::Result<()> {
        let kind: BarType = "US500-USD.QFEX-1-MINUTE-LAST-EXTERNAL".parse()?;
        let fixture: Fixture =
            serde_json::from_str(include_str!("../test_data/rest-candles.jsonl"))?;
        let bars = candles(fixture.raw.as_bytes(), spec()?, kind, fixture.ts_recv_ns)?;
        let oldest = bars.last().context("missing candle")?;
        assert_eq!(
            oldest.ts_event,
            iso8601_to_unix_nanos("2026-11-25T10:01:00Z")?
        );
        assert_eq!(oldest.ts_init, fixture.ts_recv_ns);
        assert_eq!(oldest.open.as_decimal(), Decimal::from(7109));
        assert!(oldest.volume.is_zero());
        let early = candles(fixture.raw.as_bytes(), spec()?, kind, oldest.ts_event)?;
        assert_eq!(early.len(), 1);
        let fixture: Fixture =
            serde_json::from_str(include_str!("../test_data/rest-funding.jsonl"))?;
        let funding = rates(fixture.raw.as_bytes(), spec()?, fixture.ts_recv_ns)?;
        let f = funding.first().context("missing funding rate")?;
        assert_eq!(f.rate, Decimal::from_str_exact("0.00000531")?);
        assert_eq!(f.interval, Some(60));
        assert_eq!(f.ts_event, iso8601_to_unix_nanos("2026-11-25T10:00:00Z")?);
        Ok(())
    }
}
