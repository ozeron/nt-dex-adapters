//! Pure decoders for GRVT public REST books, trade history, closed klines and funding history.
//! History endpoints page in reverse chronological order with an opaque `next` cursor.
//! A kline is closed when `close_time` equals `open_time` plus the interval; the open
//! candle reports its latest trade time instead.

use anyhow::Context;
use nautilus_core::UnixNanos;
use nautilus_model::{
    data::{Bar, BarType, FundingRateUpdate, TradeTick},
    enums::{BarAggregation, BookType, PriceType},
    orderbook::OrderBook,
    types::{Price, Quantity},
};
use rust_decimal::Decimal;
use serde::Deserialize;

use crate::{
    common::{nanos, percent_rate, price},
    parse::{Text, TickSpec, WireBook, WireTrade},
};

pub(crate) const MINUTE: u64 = 60_000_000_000;
const HOUR: u64 = 60 * MINUTE;
const DAY: u64 = 24 * HOUR;

#[derive(Deserialize)]
struct Page<T> {
    result: T,
    #[serde(default)]
    next: Option<String>,
}

pub(crate) fn next_cursor(next: Option<String>) -> Option<String> {
    next.filter(|cursor| !cursor.is_empty())
}

pub(crate) fn bar_interval(bar_type: BarType) -> anyhow::Result<(&'static str, u64)> {
    let spec = bar_type.spec();
    anyhow::ensure!(
        bar_type.is_externally_aggregated()
            && !bar_type.is_composite()
            && spec.price_type == PriceType::Last,
        "GRVT klines require standard external LAST bars"
    );
    Ok(match (spec.aggregation, spec.step.get()) {
        (BarAggregation::Minute, 1) => ("CI_1_M", MINUTE),
        (BarAggregation::Minute, 3) => ("CI_3_M", 3 * MINUTE),
        (BarAggregation::Minute, 5) => ("CI_5_M", 5 * MINUTE),
        (BarAggregation::Minute, 15) => ("CI_15_M", 15 * MINUTE),
        (BarAggregation::Minute, 30) => ("CI_30_M", 30 * MINUTE),
        (BarAggregation::Hour, 1) => ("CI_1_H", HOUR),
        (BarAggregation::Hour, 2) => ("CI_2_H", 2 * HOUR),
        (BarAggregation::Hour, 4) => ("CI_4_H", 4 * HOUR),
        (BarAggregation::Hour, 6) => ("CI_6_H", 6 * HOUR),
        (BarAggregation::Hour, 8) => ("CI_8_H", 8 * HOUR),
        (BarAggregation::Hour, 12) => ("CI_12_H", 12 * HOUR),
        (BarAggregation::Day, 1) => ("CI_1_D", DAY),
        (BarAggregation::Day, 3) => ("CI_3_D", 3 * DAY),
        (BarAggregation::Day, 5) => ("CI_5_D", 5 * DAY),
        (BarAggregation::Week, 1) => ("CI_1_W", 7 * DAY),
        _ => anyhow::bail!("unsupported GRVT kline interval {bar_type}"),
    })
}

pub(crate) fn book(body: &[u8], spec: TickSpec, depth: Option<usize>) -> anyhow::Result<OrderBook> {
    let mut page: Page<WireBook> = serde_json::from_slice(body)?;
    if let Some(depth) = depth {
        page.result.truncate(depth);
    }
    let snapshot = page.result.snapshot(spec, 0, UnixNanos::default())?;
    let mut book = OrderBook::new(spec.id, BookType::L2_MBP);
    book.apply_deltas(&snapshot)?;
    Ok(book)
}

pub(crate) fn trades(
    body: &[u8],
    spec: TickSpec,
    received: UnixNanos,
) -> anyhow::Result<(Vec<TradeTick>, Option<String>)> {
    let page: Page<Vec<WireTrade>> = serde_json::from_slice(body)?;
    let ticks = page
        .result
        .iter()
        .map(|trade| trade.tick(spec, received))
        .collect::<anyhow::Result<_>>()?;
    Ok((ticks, next_cursor(page.next)))
}

#[derive(Deserialize)]
struct WireCandle<'a> {
    #[serde(borrow)]
    open_time: Text<'a>,
    #[serde(borrow)]
    close_time: Text<'a>,
    #[serde(borrow)]
    open: Text<'a>,
    #[serde(borrow)]
    high: Text<'a>,
    #[serde(borrow)]
    low: Text<'a>,
    #[serde(borrow)]
    close: Text<'a>,
    #[serde(borrow)]
    volume_b: Text<'a>,
    trades: u64,
    instrument: &'a str,
}

#[derive(Clone, Copy, Debug)]
pub struct Candle {
    pub bar: Bar,
    pub open_time: UnixNanos,
    pub trades: u64,
}

fn volume(value: &str, lot: Quantity) -> anyhow::Result<Quantity> {
    let decimal = Decimal::from_str_exact(value)?;
    anyhow::ensure!(
        !decimal.is_sign_negative()
            && decimal
                .checked_rem(lot.as_decimal())
                .is_some_and(|remainder| remainder.is_zero()),
        "GRVT kline volume {value} is off lot {lot}"
    );
    Ok(Quantity::from_decimal_dp(decimal, lot.precision)?)
}

pub(crate) fn candles(
    body: &[u8],
    spec: TickSpec,
    bar_type: BarType,
    received: UnixNanos,
) -> anyhow::Result<(Vec<Candle>, Option<String>)> {
    let (_, span) = bar_interval(bar_type)?;
    let page: Page<Vec<WireCandle>> = serde_json::from_slice(body)?;
    let mut out = Vec::new();
    for row in page.result {
        anyhow::ensure!(
            row.instrument == spec.id.symbol.as_str(),
            "wrong GRVT kline instrument {}",
            row.instrument
        );
        let open_time = nanos(row.open_time.0)?;
        let close = open_time
            .as_u64()
            .checked_add(span)
            .context("GRVT kline close overflow")?;
        if nanos(row.close_time.0)?.as_u64() != close {
            continue;
        }
        let px = |value: &str| -> anyhow::Result<Price> { price(value, spec.tick) };
        out.push(Candle {
            bar: Bar::new_checked(
                bar_type,
                px(row.open.0)?,
                px(row.high.0)?,
                px(row.low.0)?,
                px(row.close.0)?,
                volume(row.volume_b.0, spec.lot)?,
                UnixNanos::from(close),
                received,
            )?,
            open_time,
            trades: row.trades,
        });
    }
    Ok((out, next_cursor(page.next)))
}

#[derive(Deserialize)]
struct WireFunding<'a> {
    instrument: &'a str,
    #[serde(borrow)]
    funding_rate: Text<'a>,
    #[serde(borrow)]
    funding_time: Text<'a>,
    funding_interval_hours: Option<u16>,
}

pub(crate) fn funding(
    body: &[u8],
    spec: TickSpec,
    received: UnixNanos,
) -> anyhow::Result<(Vec<FundingRateUpdate>, Option<String>)> {
    let page: Page<Vec<WireFunding>> = serde_json::from_slice(body)?;
    let rates = page
        .result
        .iter()
        .map(|row| {
            anyhow::ensure!(
                row.instrument == spec.id.symbol.as_str(),
                "wrong GRVT funding instrument {}",
                row.instrument
            );
            Ok(FundingRateUpdate::new(
                spec.id,
                percent_rate(row.funding_rate.0)?,
                row.funding_interval_hours
                    .and_then(|hours| hours.checked_mul(60))
                    .or(spec.funding_minutes),
                None,
                nanos(row.funding_time.0)?,
                received,
            ))
        })
        .collect::<anyhow::Result<_>>()?;
    Ok((rates, next_cursor(page.next)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Deserialize)]
    struct Capture {
        ts_recv_ns: u64,
        raw: String,
    }

    fn fixture(text: &str) -> anyhow::Result<(UnixNanos, String)> {
        let row: Capture = serde_json::from_str(text.lines().next().context("empty fixture")?)?;
        Ok((UnixNanos::from(row.ts_recv_ns), row.raw))
    }

    fn spec(name: &str) -> anyhow::Result<TickSpec> {
        let (received, raw) = fixture(include_str!("../test_data/all-instruments.jsonl"))?;
        crate::parse::instruments(raw.as_bytes(), received)?
            .into_iter()
            .find(|listing| listing.spec.id.symbol.as_str() == name)
            .map(|listing| listing.spec)
            .context("missing fixture instrument")
    }

    #[test]
    fn rest_book_is_ordered_and_trimmed() -> anyhow::Result<()> {
        let spec = spec("BTC_USDT_Perp")?;
        let (_, raw) = fixture(include_str!("../test_data/rest-book-BTC.jsonl"))?;
        let full = book(raw.as_bytes(), spec, None)?;
        let top = book(raw.as_bytes(), spec, Some(3))?;
        assert_eq!(full.bids(None).count(), 10);
        assert_eq!(top.bids(None).count(), 3);
        assert_eq!(top.asks(None).count(), 3);
        assert_eq!(top.best_bid_price(), full.best_bid_price());
        assert!(full.best_bid_price() < full.best_ask_price());
        assert!(full.ts_last.as_u64() > 0);
        Ok(())
    }

    #[test]
    fn closed_klines_keep_trade_counts_and_skip_open_candle() -> anyhow::Result<()> {
        let spec = spec("BTC_USDT_Perp")?;
        let bar_type: BarType = "BTC_USDT_Perp.GRVT-1-MINUTE-LAST-EXTERNAL".parse()?;
        let (received, raw) = fixture(include_str!("../test_data/rest-kline-BTC.jsonl"))?;
        let (rows, next) = candles(raw.as_bytes(), spec, bar_type, received)?;
        assert!(next.is_some());
        assert_eq!(rows.len(), 2, "open candle must be skipped");
        let traded = rows
            .iter()
            .find(|row| row.trades > 0)
            .context("no traded candle")?;
        assert_eq!(
            (traded.trades, traded.bar.volume.to_string()),
            (4, "0.017".to_owned())
        );
        assert_eq!(
            traded.bar.ts_event.as_u64() - traded.open_time.as_u64(),
            MINUTE
        );
        Ok(())
    }

    #[test]
    fn trade_history_and_funding_history_decode() -> anyhow::Result<()> {
        let spec = spec("BTC_USDT_Perp")?;
        let (received, raw) = fixture(include_str!("../test_data/rest-trade-history-BTC.jsonl"))?;
        let (ticks, next) = trades(raw.as_bytes(), spec, received)?;
        assert_eq!(ticks.len(), 2);
        assert!(next.is_some());
        assert!(ticks.iter().all(|tick| tick.ts_init == received));
        let (received, raw) = fixture(include_str!("../test_data/rest-funding-BTC.jsonl"))?;
        let (rates, _) = funding(raw.as_bytes(), spec, received)?;
        assert_eq!(rates.len(), 3);
        let expected = Decimal::from_str_exact("0.0001")?;
        assert!(
            rates
                .iter()
                .all(|rate| rate.rate == expected && rate.interval == Some(480))
        );
        Ok(())
    }
}
