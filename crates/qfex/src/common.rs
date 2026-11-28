//! Native market identity and fixed-point parsing.

use anyhow::Context;
use nautilus_model::{
    identifiers::{InstrumentId, Symbol, Venue},
    types::{Price, Quantity},
};
use rust_decimal::Decimal;

pub const QFEX: &str = "QFEX";

pub(crate) fn venue() -> Venue {
    Venue::new(QFEX)
}

pub fn instrument_id(market: &str) -> anyhow::Result<InstrumentId> {
    anyhow::ensure!(
        market
            .rsplit_once('-')
            .is_some_and(|(base, quote)| !base.is_empty() && !quote.is_empty())
            && market
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'.' | b'_')),
        "invalid Qfex perpetual symbol {market:?}"
    );
    Ok(InstrumentId::new(Symbol::new_checked(market)?, venue()))
}

pub(crate) fn price(value: &str, increment: Price) -> anyhow::Result<Price> {
    let decimal = Decimal::from_str_exact(value)?;
    let tick = increment.as_decimal();
    anyhow::ensure!(
        !tick.is_zero()
            && decimal.is_sign_positive()
            && !decimal.is_zero()
            && decimal
                .checked_rem(tick)
                .is_some_and(|remainder| remainder.is_zero()),
        "price {value} is off Qfex tick {increment}"
    );
    Price::from_decimal_dp(decimal, increment.precision).context("invalid Qfex price")
}

pub(crate) fn size(value: &str, increment: Quantity) -> anyhow::Result<Quantity> {
    let decimal = Decimal::from_str_exact(value)?;
    let lot = increment.as_decimal();
    anyhow::ensure!(
        !lot.is_zero()
            && decimal.is_sign_positive()
            && !decimal.is_zero()
            && decimal
                .checked_rem(lot)
                .is_some_and(|remainder| remainder.is_zero()),
        "size {value} is off Qfex lot {increment}"
    );
    Quantity::from_decimal_dp(decimal, increment.precision).context("invalid Qfex quantity")
}
