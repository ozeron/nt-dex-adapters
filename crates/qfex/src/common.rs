//! Native market identity and fixed-point parsing.
//! Prices must be positive and on tick. A book level may also sit at exactly zero: AAPL-USD showed
//! a displayed 36.05 bid at price 0 from 2026-11-30 (`test_data/level2-AAPL-zero-bid.jsonl`).
//! `NautilusTrader` prices may be zero, so the level is kept rather than dropping the whole book.

use nautilus_model::{
    identifiers::{InstrumentId, Symbol, Venue},
    types::Price,
};
use nt_dex_support::levels::price_decimal;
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

pub(crate) fn book_price(value: &str, increment: Price) -> anyhow::Result<Price> {
    let decimal = Decimal::from_str_exact(value)?;
    if decimal.is_zero() {
        return Ok(Price::from_raw(0, increment.precision));
    }
    price_decimal(decimal, increment)
}
