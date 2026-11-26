//! Deterministic projection of Omni marks from guest price frames and public stats.
//! Stats has no mark timestamp. Both Nautilus timestamps identify body receipt.
//! A fixed precision keeps Feather and Parquet files homogeneous. Values exceeding
//! that precision are rejected before conversion.

use nautilus_core::UnixNanos;
use nautilus_model::{
    data::MarkPriceUpdate,
    types::{Price, fixed::FIXED_PRECISION},
};
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::value::RawValue;

use crate::Market;

#[derive(Debug, thiserror::Error)]
pub enum ParseError {
    #[error("invalid stats response: {0}")]
    Decode(#[from] serde_json::Error),
    #[error("BTC-PERP is missing from Omni stats")]
    MissingListing,
    #[error("BTC-PERP occurs more than once in Omni stats")]
    DuplicateListing,
    #[error("Omni classified BTC-PERP as {0}, expected perpetual")]
    ContractType(String),
    #[error("invalid Omni price frame: {0}")]
    Frame(serde_json::Error),
    #[error("invalid Omni pricing timestamp: {0}")]
    Timestamp(String),
    #[error("invalid Omni mark: {0}")]
    InvalidMark(String),
}

#[derive(Deserialize)]
struct Stats<'a> {
    #[serde(borrow)]
    listings: Vec<Listing<'a>>,
}

#[derive(Deserialize)]
struct Listing<'a> {
    ticker: String,
    contract_type: String,
    #[serde(borrow)]
    mark_price: Option<&'a RawValue>,
}

pub fn parse_btc_mark(body: &[u8], received_at: UnixNanos) -> Result<MarkPriceUpdate, ParseError> {
    let stats: Stats<'_> = serde_json::from_slice(body)?;
    let mut listings = stats
        .listings
        .into_iter()
        .filter(|row| row.ticker == Market::Btc.ticker());
    let listing = listings.next().ok_or(ParseError::MissingListing)?;
    if listings.next().is_some() {
        return Err(ParseError::DuplicateListing);
    }
    if listing.contract_type != "perpetual" {
        return Err(ParseError::ContractType(listing.contract_type));
    }
    let raw = listing
        .mark_price
        .ok_or_else(|| ParseError::InvalidMark("missing price".to_owned()))?;
    let wire: String = serde_json::from_str(raw.get())
        .map_err(|error| ParseError::InvalidMark(error.to_string()))?;
    let price = fixed_price(&wire)?;
    Ok(MarkPriceUpdate::new(
        Market::Btc.id(),
        price,
        received_at,
        received_at,
    ))
}

#[derive(Deserialize)]
struct PriceFrame<'a> {
    channel: Option<&'a str>,
    #[serde(borrow)]
    pricing: Option<Pricing<'a>>,
}

#[derive(Deserialize)]
struct Pricing<'a> {
    price: &'a str,
    timestamp: &'a str,
}

pub fn parse_ws_mark(
    body: &[u8],
    received_at: UnixNanos,
) -> Result<Option<(Market, MarkPriceUpdate)>, ParseError> {
    let frame: PriceFrame<'_> = serde_json::from_slice(body).map_err(ParseError::Frame)?;
    let Some(market) = frame.channel.and_then(Market::from_channel) else {
        return Ok(None);
    };
    let pricing = frame
        .pricing
        .ok_or_else(|| ParseError::InvalidMark(format!("missing pricing for {}", market.id())))?;
    let ts_event = pricing
        .timestamp
        .get(10..11)
        .filter(|value| *value == "T")
        .and_then(|_| pricing.timestamp.parse().ok())
        .ok_or_else(|| ParseError::Timestamp(pricing.timestamp.to_owned()))?;
    let price = fixed_price(pricing.price)?;
    Ok(Some((
        market,
        MarkPriceUpdate::new(market.id(), price, ts_event, received_at),
    )))
}

fn fixed_price(wire: &str) -> Result<Price, ParseError> {
    let decimal = Decimal::from_str_exact(wire)
        .map_err(|error| ParseError::InvalidMark(error.to_string()))?
        .normalize();
    if decimal <= Decimal::ZERO || decimal.scale() > u32::from(FIXED_PRECISION) {
        return Err(ParseError::InvalidMark(wire.to_owned()));
    }
    Price::from_decimal_dp(decimal, FIXED_PRECISION)
        .map_err(|error| ParseError::InvalidMark(error.to_string()))
}
