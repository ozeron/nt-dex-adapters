//! Confirmed Omni perpetual identities. The guest socket's crypto key includes
//! a fixed wire selector; the venue's funding interval is separate metadata.

use std::collections::BTreeSet;

use nautilus_model::identifiers::{InstrumentId, Symbol, Venue};
use serde_json::{Value, json};

pub const VARIATIONAL: &str = "VARIATIONAL";
pub(crate) type Markets = BTreeSet<Market>;

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum Market {
    Btc,
    Nvda,
    Pepe1000,
}

impl Market {
    pub const ALL: [Self; 3] = [Self::Btc, Self::Nvda, Self::Pepe1000];

    pub fn from_ticker(ticker: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|market| market.ticker() == ticker)
    }

    pub fn from_id(id: InstrumentId) -> Option<Self> {
        if id.venue != Venue::new(VARIATIONAL) {
            return None;
        }
        Self::from_ticker(id.symbol.as_str())
    }

    pub fn id(self) -> InstrumentId {
        InstrumentId::new(Symbol::new(self.ticker()), Venue::new(VARIATIONAL))
    }

    pub(crate) const fn ticker(self) -> &'static str {
        match self {
            Self::Btc => "BTC-PERP",
            Self::Nvda => "NVDA-PERP",
            Self::Pepe1000 => "1000PEPE-PERP",
        }
    }

    pub(crate) fn from_channel(channel: &str) -> Option<Self> {
        match channel {
            "instrument_price:P-BTC-USDC-3600" => Some(Self::Btc),
            "instrument_price:P-RWA/EQY-NVDA-USDC" => Some(Self::Nvda),
            "instrument_price:P-1000PEPE-USDC-3600" => Some(Self::Pepe1000),
            _ => None,
        }
    }

    pub(crate) fn subscription(self) -> Value {
        match self {
            Self::Nvda => json!({
                "underlying": "NVDA",
                "instrument_type": "perpetual_rwa_future",
                "settlement_asset": "USDC",
                "kind": "equity"
            }),
            Self::Btc | Self::Pepe1000 => json!({
                "underlying": if self == Self::Btc { "BTC" } else { "1000PEPE" },
                "instrument_type": "perpetual_future",
                "settlement_asset": "USDC",
                "funding_interval_s": 3600
            }),
        }
    }
}
