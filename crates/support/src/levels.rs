//! Exact conversion for positive grid-aligned values and full, ordered L2 snapshots.
//! Each adapter decodes its own displayed levels, including exceptions to the order grid.
//! The caller decides which wire messages replace the book and supplies both timestamps.

use anyhow::Context;
use nautilus_core::UnixNanos;
use nautilus_model::{
    data::{BookOrder, OrderBookDelta, OrderBookDeltas},
    enums::{BookAction, OrderSide, RecordFlag},
    identifiers::InstrumentId,
    types::{Price, Quantity},
};
use rust_decimal::Decimal;

fn positive_multiple(value: Decimal, step: Decimal) -> bool {
    value > Decimal::ZERO
        && step > Decimal::ZERO
        && value
            .checked_rem(step)
            .is_some_and(|remainder| remainder.is_zero())
}

pub fn price_decimal(value: Decimal, tick: Price) -> anyhow::Result<Price> {
    anyhow::ensure!(
        positive_multiple(value, tick.as_decimal()),
        "price {value} is off tick {tick}"
    );
    Price::from_decimal_dp(value, tick.precision).context("invalid price")
}

pub fn size_decimal(value: Decimal, step: Quantity) -> anyhow::Result<Quantity> {
    anyhow::ensure!(
        positive_multiple(value, step.as_decimal()),
        "size {value} is off step {step}"
    );
    Quantity::from_decimal_dp(value, step.precision).context("invalid quantity")
}

pub fn price(value: &str, tick: Price) -> anyhow::Result<Price> {
    price_decimal(Decimal::from_str_exact(value)?, tick)
}

pub fn size(value: &str, step: Quantity) -> anyhow::Result<Quantity> {
    size_decimal(Decimal::from_str_exact(value)?, step)
}

pub fn size_or_zero(value: &str, step: Quantity) -> anyhow::Result<Quantity> {
    let decimal = Decimal::from_str_exact(value)?;
    if decimal.is_zero() {
        anyhow::ensure!(step.is_positive(), "invalid quantity step {step}");
        return Ok(Quantity::from_raw_checked(0, step.precision)?);
    }
    size_decimal(decimal, step)
}

#[expect(clippy::as_conversions, reason = "fieldless enum to its u8 repr")]
const F_SNAPSHOT: u8 = RecordFlag::F_SNAPSHOT as u8;
#[expect(clippy::as_conversions, reason = "fieldless enum to its u8 repr")]
const F_LAST: u8 = RecordFlag::F_LAST as u8;

pub fn snapshot<T>(
    id: InstrumentId,
    sequence: u64,
    event: UnixNanos,
    received: UnixNanos,
    bids: &[T],
    asks: &[T],
    decode: impl Fn(&T) -> anyhow::Result<(Price, Quantity)>,
) -> anyhow::Result<OrderBookDeltas> {
    let mut deltas = Vec::with_capacity(bids.len().saturating_add(asks.len()).saturating_add(1));
    let mut clear = OrderBookDelta::clear(id, sequence, event, received);
    clear.flags = F_SNAPSHOT;
    deltas.push(clear);
    let mut best_bid = None;
    for (side, levels) in [(OrderSide::Buy, bids), (OrderSide::Sell, asks)] {
        let mut previous = None;
        for level in levels {
            let (px, qty) = decode(level)?;
            if let Some(old) = previous {
                let ordered = if side == OrderSide::Buy {
                    px < old
                } else {
                    px > old
                };
                anyhow::ensure!(ordered, "unordered depth for {id}");
            } else if side == OrderSide::Buy {
                best_bid = Some(px);
            } else {
                anyhow::ensure!(
                    best_bid.is_none_or(|bid| bid < px),
                    "crossed depth for {id}"
                );
            }
            previous = Some(px);
            deltas.push(OrderBookDelta::new_checked(
                id,
                BookAction::Add,
                BookOrder::new(side, px, qty, 0),
                F_SNAPSHOT,
                sequence,
                event,
                received,
            )?);
        }
    }
    if let Some(last) = deltas.last_mut() {
        last.flags |= F_LAST;
    }
    OrderBookDeltas::new_checked(id, deltas)
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use super::*;

    #[test]
    fn exact_grid_never_rounds_a_positive_size_to_delete() -> anyhow::Result<()> {
        let tick = Price::from("0.250");
        let step = Quantity::from("0.10");
        assert_eq!(price("10.5000", tick)?.to_string(), "10.500");
        assert_eq!(size("0.300", step)?.to_string(), "0.30");
        assert_eq!(size_or_zero("0.000", step)?.to_string(), "0.00");
        assert!(price("10.51", tick).is_err());
        assert!(price("0", tick).is_err());
        assert!(price("1", Price::from("-0.1")).is_err());
        assert!(size("1", Quantity::from("0")).is_err());
        assert!(size_or_zero("0", Quantity::from("0")).is_err());
        assert!(size("0", step).is_err());
        assert!(size("-0.10", step).is_err());
        assert!(size_or_zero("0.04", step).is_err());
        assert!(size_or_zero("0.00000000000000000000000000001", step).is_err());
        Ok(())
    }

    fn batch(bids: &[&str], asks: &[&str]) -> anyhow::Result<OrderBookDeltas> {
        let reads = Cell::new(0_usize);
        let batch = snapshot(
            "BTC.TEST".parse()?,
            123,
            500.into(),
            499.into(),
            bids,
            asks,
            |raw| {
                reads.set(reads.get().saturating_add(1));
                Ok((price(raw, Price::from("0.10"))?, Quantity::from("1.000")))
            },
        )?;
        assert_eq!(reads.get(), bids.len().saturating_add(asks.len()));
        Ok(batch)
    }

    #[test]
    fn full_and_empty_snapshots_have_one_last_flag_and_keep_clocks() -> anyhow::Result<()> {
        for (bids, asks) in [
            (&[][..], &[][..]),
            (&["1"][..], &[][..]),
            (&[][..], &["2"][..]),
            (&["1.2", "1.1"][..], &["2", "3"][..]),
        ] {
            let data = batch(bids, asks)?;
            assert_eq!(
                data.deltas.len(),
                bids.len().saturating_add(asks.len()).saturating_add(1)
            );
            let mut prices = bids.iter().chain(asks);
            for (index, row) in data.deltas.iter().enumerate() {
                let last = index.saturating_add(1) == data.deltas.len();
                assert_eq!(
                    row.flags,
                    if last {
                        F_SNAPSHOT | F_LAST
                    } else {
                        F_SNAPSHOT
                    }
                );
                assert_eq!(row.sequence, 123);
                assert_eq!(row.ts_event, UnixNanos::from(500));
                assert_eq!(row.ts_init, UnixNanos::from(499));
                if index == 0 {
                    assert_eq!(row.action, BookAction::Clear);
                } else {
                    assert_eq!(row.action, BookAction::Add);
                    let wire_price = prices.next().context("missing wire level")?;
                    assert_eq!(row.order.price.raw(), Price::from(*wire_price).raw());
                    assert_eq!(row.order.size.raw(), Quantity::from("1.000").raw());
                    assert_eq!(
                        row.order.side,
                        Some(if index <= bids.len() {
                            OrderSide::Buy
                        } else {
                            OrderSide::Sell
                        })
                    );
                    assert_eq!(row.order.price.precision, 2);
                    assert_eq!(row.order.size.precision, 3);
                }
            }
        }
        Ok(())
    }

    #[test]
    fn rejects_locked_crossed_duplicate_and_inverted_levels() {
        for (bids, asks) in [
            (&["1"][..], &["1"][..]),
            (&["2"][..], &["1"][..]),
            (&["1", "1"][..], &[][..]),
            (&["1", "2"][..], &[][..]),
            (&[][..], &["2", "1"][..]),
            (&[][..], &["1", "1"][..]),
        ] {
            assert!(batch(bids, asks).is_err());
        }
    }
}
