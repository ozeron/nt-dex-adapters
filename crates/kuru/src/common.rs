//! Kuru market identity, the shared market specs and native integer scaling.
//! Kuru markets are spot pairs keyed by a 20-byte contract address. Prices are signed integers
//! in the market's price precision (pp) and sizes unsigned integers in its size precision (sp);
//! both precisions are powers of ten. A price must sit on the market's native tick, and the
//! instrument keeps the tick's decimals and every size decimal, so no value is rounded.

use std::{
    collections::HashMap,
    fmt,
    sync::{Arc, RwLock},
};

use anyhow::Context;
use nautilus_model::{
    identifiers::{InstrumentId, Symbol, Venue},
    types::{Price, Quantity},
};
use rust_decimal::Decimal;

pub const KURU: &str = "KURU";

pub(crate) fn venue() -> Venue {
    Venue::new(KURU)
}

#[derive(Clone, Copy, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct Address(pub [u8; 20]);

impl Address {
    pub fn parse(text: &str) -> anyhow::Result<Self> {
        let hex = text
            .strip_prefix("0x")
            .filter(|hex| hex.len() == 40)
            .with_context(|| format!("invalid Kuru market address {text:?}"))?;
        let mut bytes = [0_u8; 20];
        for (slot, pair) in bytes.iter_mut().zip(hex.as_bytes().as_chunks::<2>().0) {
            let pair = std::str::from_utf8(pair)?;
            *slot = u8::from_str_radix(pair, 16)
                .with_context(|| format!("invalid Kuru market address {text:?}"))?;
        }
        Ok(Self(bytes))
    }
}

impl fmt::Display for Address {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("0x")?;
        for byte in self.0 {
            write!(f, "{byte:02x}")?;
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MarketSpec {
    pub id: InstrumentId,
    pub address: Address,
    pub price_scale: u32,
    pub size_scale: u32,
    pub tick_raw: u64,
    pub tick: Price,
    pub step: Quantity,
}

impl MarketSpec {
    pub fn price(&self, raw: i128) -> anyhow::Result<Price> {
        let tick = i128::from(self.tick_raw);
        anyhow::ensure!(
            raw > 0 && raw.checked_rem(tick) == Some(0),
            "Kuru price {raw} is off the {} tick {}",
            self.id,
            self.tick_raw
        );
        let decimal = Decimal::try_from_i128_with_scale(raw, self.price_scale)
            .with_context(|| format!("Kuru price {raw} out of range"))?;
        Ok(Price::from_decimal_dp(decimal, self.tick.precision)?)
    }

    pub fn size(&self, raw: u128) -> anyhow::Result<Quantity> {
        let signed = i128::try_from(raw).context("Kuru size out of range")?;
        let decimal = Decimal::try_from_i128_with_scale(signed, self.size_scale)
            .with_context(|| format!("Kuru size {raw} out of range"))?;
        Ok(Quantity::from_decimal_dp(decimal, self.step.precision)?)
    }
}

#[derive(Clone, Debug, Default)]
pub(crate) struct Specs {
    markets: Arc<RwLock<HashMap<String, MarketSpec>>>,
    pub(crate) refresh_lock: Arc<tokio::sync::Mutex<()>>,
    pub(crate) definitions: Arc<std::sync::Mutex<HashMap<String, serde_json::Value>>>,
    pub(crate) refresh_requested: Arc<tokio::sync::Notify>,
}

impl Specs {
    pub(crate) fn get(&self, symbol: &str) -> anyhow::Result<Option<MarketSpec>> {
        self.read(|specs| specs.get(symbol).copied())
    }

    pub(crate) fn read<R>(
        &self,
        f: impl FnOnce(&HashMap<String, MarketSpec>) -> R,
    ) -> anyhow::Result<R> {
        let specs = self
            .markets
            .read()
            .map_err(|_| anyhow::anyhow!("Kuru specs lock poisoned"))?;
        Ok(f(&specs))
    }

    pub(crate) fn write<R>(
        &self,
        f: impl FnOnce(&mut HashMap<String, MarketSpec>) -> R,
    ) -> anyhow::Result<R> {
        let mut specs = self
            .markets
            .write()
            .map_err(|_| anyhow::anyhow!("Kuru specs lock poisoned"))?;
        Ok(f(&mut specs))
    }
}

pub fn instrument_id(symbol: &str) -> anyhow::Result<InstrumentId> {
    anyhow::ensure!(
        !symbol.is_empty() && symbol.bytes().all(|c| c.is_ascii_alphanumeric()),
        "invalid Kuru symbol {symbol:?}"
    );
    Ok(InstrumentId::new(Symbol::new_checked(symbol)?, venue()))
}

pub(crate) fn power_of_ten(text: &str, max: u32) -> anyhow::Result<u32> {
    let value: u128 = text
        .parse()
        .with_context(|| format!("invalid Kuru precision {text:?}"))?;
    let mut scale = 0_u32;
    let mut rest = value;
    while rest > 1 && rest.is_multiple_of(10) {
        rest /= 10;
        scale = scale.saturating_add(1);
    }
    anyhow::ensure!(
        rest == 1 && scale <= max,
        "Kuru precision {text} is not a power of ten up to 1e{max}"
    );
    Ok(scale)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn addresses_round_trip_in_lowercase() -> anyhow::Result<()> {
        let address = Address::parse("0x8121EE960066e4344A213F9aC7502395502aEe7a")?;
        assert_eq!(
            address.to_string(),
            "0x8121ee960066e4344a213f9ac7502395502aee7a"
        );
        assert!(Address::parse("8121ee960066e4344a213f9ac7502395502aee7a").is_err());
        assert!(Address::parse("0x8121ee").is_err());
        Ok(())
    }

    #[test]
    fn precisions_must_be_powers_of_ten() -> anyhow::Result<()> {
        assert_eq!(power_of_ten("1", 16)?, 0);
        assert_eq!(power_of_ten("10000", 16)?, 4);
        assert_eq!(power_of_ten("10000000000", 16)?, 10);
        assert!(power_of_ten("0", 16).is_err());
        assert!(power_of_ten("250", 16).is_err());
        assert!(power_of_ten("100000000000000000", 16).is_err());
        Ok(())
    }
}
