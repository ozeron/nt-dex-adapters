//! Native market identity.

use nautilus_model::identifiers::{InstrumentId, Symbol, Venue};

pub const ONDO_PERPS: &str = "ONDO_PERPS";

pub(crate) fn venue() -> Venue {
    Venue::new(ONDO_PERPS)
}

pub fn instrument_id(market: &str) -> anyhow::Result<InstrumentId> {
    anyhow::ensure!(
        market.ends_with("-USD.P")
            && market
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'.' | b'_')),
        "invalid Ondo perpetual symbol {market:?}"
    );
    Ok(InstrumentId::new(Symbol::new_checked(market)?, venue()))
}
