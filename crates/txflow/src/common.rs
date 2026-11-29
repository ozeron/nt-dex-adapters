//! Native market identity and exact decimal parsing on venue increments. Candle volume may be zero.

use anyhow::Context;
use nautilus_core::UnixNanos;
use nautilus_model::{
    identifiers::{InstrumentId, Symbol, Venue},
    types::{Price, Quantity},
};
use rust_decimal::Decimal;

pub const TXFLOW: &str = "TXFLOW";

pub(crate) fn venue() -> Venue {
    Venue::new(TXFLOW)
}

pub fn instrument_id(name: &str) -> anyhow::Result<InstrumentId> {
    anyhow::ensure!(
        name.rsplit_once('-')
            .is_some_and(|(base, quote)| !base.is_empty() && !quote.is_empty())
            && name.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'-'),
        "invalid TxFlow perpetual name {name:?}"
    );
    Ok(InstrumentId::new(Symbol::new_checked(name)?, venue()))
}

fn on_step(value: &str, step: Decimal, what: &str) -> anyhow::Result<Decimal> {
    let decimal = Decimal::from_str_exact(value)?;
    anyhow::ensure!(
        !step.is_zero()
            && decimal.is_sign_positive()
            && !decimal.is_zero()
            && decimal
                .checked_rem(step)
                .is_some_and(|remainder| remainder.is_zero()),
        "{what} {value} is off TxFlow step {step}"
    );
    Ok(decimal)
}

pub(crate) fn price(value: &str, tick: Price) -> anyhow::Result<Price> {
    let decimal = on_step(value, tick.as_decimal(), "price")?;
    Price::from_decimal_dp(decimal, tick.precision).context("invalid TxFlow price")
}

pub(crate) fn size(value: &str, lot: Quantity) -> anyhow::Result<Quantity> {
    let decimal = on_step(value, lot.as_decimal(), "size")?;
    Quantity::from_decimal_dp(decimal, lot.precision).context("invalid TxFlow quantity")
}

pub(crate) fn volume(value: &str, lot: Quantity) -> anyhow::Result<Quantity> {
    if Decimal::from_str_exact(value)?.is_zero() {
        return Ok(Quantity::zero(lot.precision));
    }
    size(value, lot)
}

pub(crate) fn millis(value: u64) -> anyhow::Result<UnixNanos> {
    value
        .checked_mul(1_000_000)
        .map(UnixNanos::from)
        .context("TxFlow timestamp overflow")
}
