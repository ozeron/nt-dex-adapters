//! Pure decoders for `RISEx` REST candles and settled funding.
//!
//! `trading-view-data` serves 1m, 5m, 15m, 1h, 4h, 1d and 1w candles. Any other interval is
//! silently answered with 1m candles, so the interval is checked before the request and the
//! returned label after it. Candle `time` is the interval open; weeks start Thursday 00:00 UTC.
//! The open interval is included in responses and minutes without trades are absent. Candles
//! are gapless: each opens at the previous candle's close, and its high and low include that open. Volume is
//! base quantity for every price source. LAST prices sit on the instrument tick, MID prices on
//! half ticks (one more decimal), and MARK prices carry 18 decimals, rounded half-even to 16.
//!
//! `funding-rate-history` returns settled hourly rates, newest first. Each record becomes a
//! `FundingRateUpdate` at the settlement block time with the period length as its interval. The
//! settlement block can land a few seconds after the period end.

use anyhow::Context;
use nautilus_core::UnixNanos;
use nautilus_model::{
    data::{Bar, BarType, FundingRateUpdate},
    enums::{BarAggregation, PriceType},
    types::{Price, Quantity, fixed::FIXED_PRECISION},
};
use nt_dex_support::levels::price_decimal as price;
use rust_decimal::{Decimal, RoundingStrategy};
use serde::Deserialize;

use crate::{
    common::decimal,
    parse::{MarketSpec, Response},
};

pub(crate) const MINUTE: u64 = 60_000_000_000;
pub(crate) const HOUR: u64 = 60 * MINUTE;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Interval {
    pub width: u64,
    pub label: &'static str,
    pub source: &'static str,
    pub price_type: PriceType,
}

pub(crate) fn bar_interval(bar_type: BarType) -> anyhow::Result<Interval> {
    let spec = bar_type.spec();
    anyhow::ensure!(
        bar_type.is_externally_aggregated() && !bar_type.is_composite(),
        "RISEx candles require standard external bars, not {bar_type}"
    );
    let (width, label) = match (spec.aggregation, spec.step.get()) {
        (BarAggregation::Minute, 1) => (MINUTE, "1m"),
        (BarAggregation::Minute, 5) => (5 * MINUTE, "5m"),
        (BarAggregation::Minute, 15) => (15 * MINUTE, "15m"),
        (BarAggregation::Hour, 1) => (HOUR, "1h"),
        (BarAggregation::Hour, 4) => (4 * HOUR, "4h"),
        (BarAggregation::Day, 1) => (24 * HOUR, "1d"),
        (BarAggregation::Week, 1) => (168 * HOUR, "1w"),
        _ => anyhow::bail!("unsupported RISEx candle interval {bar_type}"),
    };
    let source = match spec.price_type {
        PriceType::Last => "PRICE_SOURCE_LAST",
        PriceType::Mid => "PRICE_SOURCE_MID",
        PriceType::Mark => "PRICE_SOURCE_MARK",
        other => anyhow::bail!("RISEx candles have no {other} price source"),
    };
    Ok(Interval {
        width,
        label,
        source,
        price_type: spec.price_type,
    })
}

fn bar_price(value: &str, spec: MarketSpec, price_type: PriceType) -> anyhow::Result<Price> {
    let value = decimal(value)?;
    match price_type {
        PriceType::Last => price(value, spec.tick),
        PriceType::Mid => {
            let precision = spec.tick.precision.saturating_add(1);
            anyhow::ensure!(
                value > Decimal::ZERO && value.normalize().scale() <= u32::from(precision),
                "RISEx mid candle price {value} is finer than half a tick"
            );
            Ok(Price::from_decimal_dp(value, precision)?)
        }
        _ => {
            let rounded = value.round_dp_with_strategy(
                u32::from(FIXED_PRECISION),
                RoundingStrategy::MidpointNearestEven,
            );
            anyhow::ensure!(rounded > Decimal::ZERO, "non-positive RISEx candle {value}");
            Ok(Price::from_decimal_dp(rounded, FIXED_PRECISION)?)
        }
    }
}

#[derive(Deserialize)]
struct WireCandle<'a> {
    market_id: &'a str,
    interval: &'a str,
    time: &'a str,
    open: &'a str,
    high: &'a str,
    low: &'a str,
    close: &'a str,
    volume: &'a str,
}

#[derive(Deserialize)]
struct WireCandles<'a> {
    #[serde(borrow, default)]
    data: Vec<WireCandle<'a>>,
}

pub(crate) fn candles(
    body: &[u8],
    spec: MarketSpec,
    bar_type: BarType,
    received: UnixNanos,
) -> anyhow::Result<Vec<Bar>> {
    let interval = bar_interval(bar_type)?;
    let response: Response<WireCandles<'_>> = serde_json::from_slice(body)?;
    let market = spec.market_id.to_string();
    response
        .data
        .data
        .into_iter()
        .map(|row| {
            anyhow::ensure!(row.market_id == market, "wrong RISEx candle market");
            anyhow::ensure!(
                row.interval == interval.label,
                "RISEx answered {} candles for {bar_type}",
                row.interval
            );
            let open_time: u64 = row.time.parse()?;
            anyhow::ensure!(
                open_time.is_multiple_of(MINUTE),
                "RISEx candle time {open_time} is not on a minute"
            );
            let volume = decimal(row.volume)?;
            anyhow::ensure!(
                !volume.is_sign_negative()
                    && volume.normalize().scale() <= u32::from(spec.lot.precision),
                "RISEx candle volume {volume} is off the size step"
            );
            Bar::new_checked(
                bar_type,
                bar_price(row.open, spec, interval.price_type)?,
                bar_price(row.high, spec, interval.price_type)?,
                bar_price(row.low, spec, interval.price_type)?,
                bar_price(row.close, spec, interval.price_type)?,
                Quantity::from_decimal_dp(volume, spec.lot.precision)?,
                UnixNanos::from(
                    open_time
                        .checked_add(interval.width)
                        .context("RISEx candle close overflow")?,
                ),
                received,
            )
        })
        .collect()
}

#[derive(Deserialize)]
struct WireSettlement<'a> {
    funding_rate: &'a str,
    start_time: &'a str,
    end_time: &'a str,
    block_time: &'a str,
}

#[derive(Deserialize)]
struct WireSettlements<'a> {
    #[serde(borrow, default)]
    records: Vec<WireSettlement<'a>>,
    #[serde(default)]
    has_next_page: bool,
}

pub(crate) struct SettlementPage {
    pub rates: Vec<FundingRateUpdate>,
    pub has_next_page: bool,
}

pub(crate) fn settlements(
    body: &[u8],
    spec: MarketSpec,
    received: UnixNanos,
) -> anyhow::Result<SettlementPage> {
    let response: Response<WireSettlements<'_>> = serde_json::from_slice(body)?;
    let rates = response
        .data
        .records
        .into_iter()
        .map(|row| {
            let start: u64 = row.start_time.parse()?;
            let end: u64 = row.end_time.parse()?;
            let period = end
                .checked_sub(start)
                .context("RISEx funding period ends early")?;
            anyhow::ensure!(
                period > 0 && period.is_multiple_of(MINUTE),
                "RISEx funding period {period} is not whole minutes"
            );
            let settled: u64 = row.block_time.parse()?;
            Ok(FundingRateUpdate::new(
                spec.id,
                decimal(row.funding_rate)?,
                Some(u16::try_from(period / MINUTE)?),
                None,
                UnixNanos::from(settled),
                received,
            ))
        })
        .collect::<anyhow::Result<_>>()?;
    Ok(SettlementPage {
        rates,
        has_next_page: response.data.has_next_page,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    #[derive(Deserialize)]
    struct Capture {
        ts_recv_ns: u64,
        raw: String,
    }

    fn btc() -> anyhow::Result<MarketSpec> {
        let row: Capture = serde_json::from_str(include_str!("../test_data/markets.jsonl"))?;
        let specs: HashMap<u32, MarketSpec> =
            crate::parse::markets(row.raw.as_bytes(), row.ts_recv_ns.into())?
                .into_iter()
                .map(|l| (l.spec.market_id, l.spec))
                .collect();
        specs.get(&1).copied().context("missing BTC")
    }

    fn rows(text: &str) -> anyhow::Result<Vec<Capture>> {
        text.lines().map(|l| Ok(serde_json::from_str(l)?)).collect()
    }

    #[test]
    fn captured_candles_close_one_interval_after_open() -> anyhow::Result<()> {
        let spec = btc()?;
        for (row, kind) in rows(include_str!("../test_data/rest-candles.jsonl"))?
            .iter()
            .zip(["LAST", "MID", "MARK"])
        {
            let bar_type: BarType = format!("BTC-PERP.RISEX-1-MINUTE-{kind}-EXTERNAL")
                .parse()
                .map_err(anyhow::Error::msg)?;
            let bars = candles(row.raw.as_bytes(), spec, bar_type, row.ts_recv_ns.into())?;
            assert_ne!(bars.len(), 0);
            let raw: serde_json::Value = serde_json::from_str(&row.raw)?;
            let open: u64 = raw
                .pointer("/data/data/0/time")
                .and_then(serde_json::Value::as_str)
                .context("missing time")?
                .parse()?;
            let first = bars.first().context("no bars")?;
            assert_eq!(first.ts_event.as_u64(), open + MINUTE);
            assert_eq!(first.ts_init, UnixNanos::from(row.ts_recv_ns));
            let precision = match kind {
                "LAST" => spec.tick.precision,
                "MID" => spec.tick.precision + 1,
                _ => FIXED_PRECISION,
            };
            assert_eq!(first.close.precision, precision);
            assert_eq!(first.volume.precision, spec.lot.precision);
        }
        Ok(())
    }

    #[test]
    fn fallback_interval_is_refused() -> anyhow::Result<()> {
        let spec = btc()?;
        let row: Capture = serde_json::from_str(
            include_str!("../test_data/rest-candles.jsonl")
                .lines()
                .next()
                .context("empty fixture")?,
        )?;
        let five: BarType = "BTC-PERP.RISEX-5-MINUTE-LAST-EXTERNAL"
            .parse()
            .map_err(anyhow::Error::msg)?;
        assert!(candles(row.raw.as_bytes(), spec, five, row.ts_recv_ns.into()).is_err());
        let thirty: BarType = "BTC-PERP.RISEX-30-MINUTE-LAST-EXTERNAL"
            .parse()
            .map_err(anyhow::Error::msg)?;
        assert!(bar_interval(thirty).is_err());
        Ok(())
    }

    #[test]
    fn settled_funding_keeps_period_and_block_time() -> anyhow::Result<()> {
        let spec = btc()?;
        let row: Capture = serde_json::from_str(include_str!("../test_data/rest-funding.jsonl"))?;
        let page = settlements(row.raw.as_bytes(), spec, row.ts_recv_ns.into())?;
        assert_ne!(page.rates.len(), 0);
        for rate in &page.rates {
            assert_eq!(rate.interval, Some(60));
            assert_eq!(rate.next_funding_ns, None);
            assert!(rate.ts_event.as_u64() % HOUR < MINUTE);
        }
        Ok(())
    }
}
