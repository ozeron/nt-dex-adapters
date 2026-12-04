//! Native market identity and exact decimal conversion.
//! `RISEx` names markets `BTC/USDC` and addresses them by numeric `market_id`. A `/` would
//! leak into catalog paths, so the Nautilus symbol is `BTC-PERP` and the native name is
//! kept as the raw symbol. Book and trade channels send decimal strings; `oracle` sends
//! integer wei with 18 decimals.

use anyhow::Context;
use nautilus_model::{
    identifiers::{InstrumentId, Symbol, Venue},
    types::{Price, Quantity},
};
use rust_decimal::Decimal;

pub const RISEX: &str = "RISEX";
const WEI_DECIMALS: u32 = 18;

pub(crate) fn venue() -> Venue {
    Venue::new(RISEX)
}

pub fn instrument_id(base: &str) -> anyhow::Result<InstrumentId> {
    let base = base.strip_suffix("-PERP").unwrap_or(base);
    anyhow::ensure!(
        !base.is_empty() && base.bytes().all(|c| c.is_ascii_alphanumeric()),
        "invalid RISEx base asset {base:?}"
    );
    Ok(InstrumentId::new(
        Symbol::new_checked(format!("{base}-PERP"))?,
        venue(),
    ))
}

pub(crate) fn decimal(value: &str) -> anyhow::Result<Decimal> {
    Decimal::from_str_exact(value).with_context(|| format!("invalid RISEx decimal {value:?}"))
}

fn on_grid(value: Decimal, step: Decimal) -> bool {
    !step.is_zero()
        && value
            .checked_rem(step)
            .is_some_and(|remainder| remainder.is_zero())
}

pub(crate) fn price(value: Decimal, tick: Price) -> anyhow::Result<Price> {
    anyhow::ensure!(
        value.is_sign_positive() && !value.is_zero() && on_grid(value, tick.as_decimal()),
        "price {value} is off RISEx tick {tick}"
    );
    Price::from_decimal_dp(value, tick.precision).context("invalid RISEx price")
}

pub(crate) fn size(value: Decimal, lot: Quantity) -> anyhow::Result<Quantity> {
    anyhow::ensure!(
        value.is_sign_positive() && !value.is_zero() && on_grid(value, lot.as_decimal()),
        "size {value} is off RISEx step {lot}"
    );
    Quantity::from_decimal_dp(value, lot.precision).context("invalid RISEx quantity")
}

pub(crate) fn from_wei(value: &str) -> anyhow::Result<Decimal> {
    anyhow::ensure!(
        !value.is_empty() && value.bytes().all(|c| c.is_ascii_digit()),
        "invalid RISEx wei value {value:?}"
    );
    let raw: i128 = value.parse()?;
    Decimal::try_from_i128_with_scale(raw, WEI_DECIMALS)
        .with_context(|| format!("RISEx wei value out of range: {value}"))
}

pub(crate) fn to_wei(value: Decimal) -> anyhow::Result<i128> {
    let scale = value.scale();
    anyhow::ensure!(
        scale <= WEI_DECIMALS,
        "RISEx value {value} is finer than wei"
    );
    let factor = 10_i128
        .checked_pow(WEI_DECIMALS.saturating_sub(scale))
        .context("wei scale overflow")?;
    value
        .mantissa()
        .checked_mul(factor)
        .with_context(|| format!("RISEx wei overflow for {value}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wei_round_trip_is_exact() -> anyhow::Result<()> {
        let value = from_wei("60547986020002405767569")?;
        assert_eq!(value.to_string(), "60547.986020002405767569");
        assert_eq!(to_wei(value)?, 60_547_986_020_002_405_767_569);
        assert_eq!(to_wei(decimal("63218.5")?)?, 63_218_500_000_000_000_000_000);
        assert!(from_wei("-1").is_err());
        assert!(to_wei(decimal("0.0000000000000000001")?).is_err());
        Ok(())
    }

    #[test]
    fn symbols_are_path_safe() -> anyhow::Result<()> {
        assert_eq!(instrument_id("BTC")?.to_string(), "BTC-PERP.RISEX");
        assert_eq!(instrument_id("BTC-PERP")?.to_string(), "BTC-PERP.RISEX");
        assert!(instrument_id("BTC/USDC").is_err());
        Ok(())
    }

    #[test]
    fn grid_checks_reject_off_step_values() -> anyhow::Result<()> {
        let tick: Price = "0.1".parse().map_err(anyhow::Error::msg)?;
        assert_eq!(price(decimal("60542.8")?, tick)?.to_string(), "60542.8");
        assert!(price(decimal("60542.85")?, tick).is_err());
        assert!(price(decimal("0")?, tick).is_err());
        Ok(())
    }
}
