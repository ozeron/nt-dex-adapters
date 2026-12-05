//! Native GRVT market identity, the shared instrument specs, fixed-point parsing and wire
//! timestamps.
//! Prices and sizes must sit exactly on the instrument tick and base-decimal step; reference
//! prices (mark, index) keep GRVT's nine published decimals at precision 9.

use std::{
    collections::HashMap,
    sync::{Arc, RwLock},
};

use anyhow::Context;
use nautilus_core::UnixNanos;
use nautilus_model::{
    identifiers::{InstrumentId, Symbol, Venue},
    types::{Price, Quantity},
};
use rust_decimal::Decimal;

use crate::parse::TickSpec;

pub const GRVT: &str = "GRVT";
pub(crate) const REFERENCE_DECIMALS: u8 = 9;

pub(crate) fn venue() -> Venue {
    Venue::new(GRVT)
}

#[derive(Clone, Debug, Default)]
pub(crate) struct Specs(Arc<RwLock<HashMap<String, TickSpec>>>);

impl Specs {
    pub(crate) fn get(&self, symbol: &str) -> anyhow::Result<Option<TickSpec>> {
        self.read(|specs| specs.get(symbol).copied())
    }

    pub(crate) fn read<R>(
        &self,
        f: impl FnOnce(&HashMap<String, TickSpec>) -> R,
    ) -> anyhow::Result<R> {
        let specs = self
            .0
            .read()
            .map_err(|_| anyhow::anyhow!("GRVT specs lock poisoned"))?;
        Ok(f(&specs))
    }

    pub(crate) fn write<R>(
        &self,
        f: impl FnOnce(&mut HashMap<String, TickSpec>) -> R,
    ) -> anyhow::Result<R> {
        let mut specs = self
            .0
            .write()
            .map_err(|_| anyhow::anyhow!("GRVT specs lock poisoned"))?;
        Ok(f(&mut specs))
    }
}

pub fn instrument_id(instrument: &str) -> anyhow::Result<InstrumentId> {
    let mut parts = instrument.split('_');
    anyhow::ensure!(
        matches!(
            (parts.next(), parts.next(), parts.next(), parts.next()),
            (Some(base), Some(quote), Some("Perp"), None) if !base.is_empty() && !quote.is_empty()
        ) && instrument
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || c == b'_'),
        "invalid GRVT perpetual instrument {instrument:?}"
    );
    Ok(InstrumentId::new(Symbol::new_checked(instrument)?, venue()))
}

pub(crate) fn increment<T: std::str::FromStr<Err = String>>(value: &str) -> anyhow::Result<T> {
    let decimal = Decimal::from_str_exact(value)?.normalize();
    anyhow::ensure!(
        decimal.is_sign_positive() && !decimal.is_zero(),
        "invalid GRVT increment {value}"
    );
    decimal.to_string().parse().map_err(anyhow::Error::msg)
}

fn on_step(value: &str, step: Decimal) -> anyhow::Result<Decimal> {
    let decimal = Decimal::from_str_exact(value)?;
    anyhow::ensure!(
        !step.is_zero()
            && decimal.is_sign_positive()
            && !decimal.is_zero()
            && decimal
                .checked_rem(step)
                .is_some_and(|remainder| remainder.is_zero()),
        "{value} is off GRVT step {step}"
    );
    Ok(decimal)
}

pub(crate) fn price(value: &str, tick: Price) -> anyhow::Result<Price> {
    Price::from_decimal_dp(on_step(value, tick.as_decimal())?, tick.precision)
        .context("invalid GRVT price")
}

pub(crate) fn size(value: &str, step: Quantity) -> anyhow::Result<Quantity> {
    Quantity::from_decimal_dp(on_step(value, step.as_decimal())?, step.precision)
        .context("invalid GRVT quantity")
}

pub(crate) fn is_zero(value: &str) -> anyhow::Result<bool> {
    Ok(Decimal::from_str_exact(value)?.is_zero())
}

pub(crate) fn reference_price(value: &str) -> anyhow::Result<Price> {
    let decimal = Decimal::from_str_exact(value)?;
    anyhow::ensure!(
        decimal > Decimal::ZERO && decimal.normalize().scale() <= u32::from(REFERENCE_DECIMALS),
        "GRVT reference price {value} has more than {REFERENCE_DECIMALS} decimals"
    );
    Ok(Price::from_decimal_dp(decimal, REFERENCE_DECIMALS)?)
}

pub(crate) fn nanos(value: &str) -> anyhow::Result<UnixNanos> {
    let ns: u64 = value
        .parse()
        .with_context(|| format!("invalid GRVT timestamp {value:?}"))?;
    anyhow::ensure!(ns > 0, "zero GRVT timestamp");
    Ok(UnixNanos::from(ns))
}

pub(crate) fn percent_rate(value: &str) -> anyhow::Result<Decimal> {
    Decimal::from_str_exact(value)?
        .checked_div(Decimal::ONE_HUNDRED)
        .context("invalid GRVT funding rate")
}
