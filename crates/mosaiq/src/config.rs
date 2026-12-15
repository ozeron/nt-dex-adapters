//! An explicit per-account route allowlist. Production has a fixed origin.
//! A trading key is required even for quota reads. Writes require separate opt-in.

use std::{any::Any, fmt, sync::Arc, time::Duration};

use anyhow::{Context, ensure};
use nautilus_common::factories::ClientConfig;
use nautilus_model::{
    identifiers::{AccountId, InstrumentId},
    types::fixed::FIXED_PRECISION,
};
use rust_decimal::Decimal;
use serde_json::Value;

#[derive(Clone, Debug)]
pub struct Route {
    pub instrument_id: InstrumentId,
    pub venue: String,
    pub asset: String,
    pub venue_symbol: String,
    pub price_precision: u8,
    pub size_precision: u8,
}

#[derive(Clone)]
pub struct MosaiqExecutionClientConfig {
    pub account_id: AccountId,
    pub user: String,
    pub routes: Vec<Route>,
    pub writes_enabled: bool,
    pub market_slippage: Option<Decimal>,
    pub cancel_reserve: u64,
    pub timeout: Duration,
    pub max_queue_age: Duration,
    pub(crate) token: Arc<str>,
    pub(crate) base: String,
}

impl fmt::Debug for MosaiqExecutionClientConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MosaiqExecutionClientConfig")
            .field("account_id", &self.account_id)
            .field("routes", &self.routes)
            .field("writes_enabled", &self.writes_enabled)
            .finish_non_exhaustive()
    }
}

impl ClientConfig for MosaiqExecutionClientConfig {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

impl MosaiqExecutionClientConfig {
    pub fn new(account_id: AccountId, user: String, api_key: String, routes: Vec<Route>) -> Self {
        Self {
            account_id,
            user,
            token: api_key.into(),
            routes,
            writes_enabled: false,
            market_slippage: None,
            cancel_reserve: 20,
            timeout: Duration::from_secs(10),
            max_queue_age: Duration::from_millis(100),
            base: "https://production.mosaiq.0d.finance".into(),
        }
    }

    pub(crate) fn validate(&self) -> anyhow::Result<()> {
        ensure!(
            self.account_id.get_issuer().as_str() == "MOSAIQ",
            "expected a MOSAIQ account"
        );
        ensure!(
            !self.max_queue_age.is_zero() && self.max_queue_age <= self.timeout,
            "invalid queue lifetime"
        );
        ensure!(!self.routes.is_empty(), "no Mosaiq routes");
        for (i, r) in self.routes.iter().enumerate() {
            ensure!(
                matches!(r.venue.as_str(), "hyperliquid" | "lighter")
                    && r.instrument_id
                        .venue
                        .as_str()
                        .eq_ignore_ascii_case(&r.venue),
                "unsupported or mismatched execution venue"
            );
            ensure!(
                !r.asset.trim().is_empty()
                    && !r.venue_symbol.trim().is_empty()
                    && r.price_precision <= FIXED_PRECISION
                    && r.size_precision <= FIXED_PRECISION,
                "invalid Mosaiq route"
            );
            let suffix = if r.venue == "lighter" {
                "-PERP"
            } else {
                "-USD-PERP"
            };
            let base = r
                .instrument_id
                .symbol
                .as_str()
                .strip_suffix(suffix)
                .context("expected a native core perpetual symbol")?;
            ensure!(
                base == r.venue_symbol || base == r.asset,
                "native instrument does not match the Mosaiq asset or venue symbol"
            );
            ensure!(
                !self
                    .routes
                    .iter()
                    .take(i)
                    .any(|s| s.instrument_id == r.instrument_id
                        || (s.venue == r.venue
                            && (s.asset == r.asset || s.venue_symbol == r.venue_symbol))),
                "ambiguous Mosaiq route"
            );
        }
        Ok(())
    }

    pub(crate) fn route(&self, id: InstrumentId) -> anyhow::Result<&Route> {
        self.routes
            .iter()
            .find(|r| r.instrument_id == id)
            .with_context(|| format!("no Mosaiq route for {id}"))
    }

    pub(crate) fn resolve(&self, row: &Value) -> anyhow::Result<&Route> {
        let asset = row
            .get("a")
            .or_else(|| row.get("coin"))
            .and_then(Value::as_str)
            .context("missing asset")?;
        let venue = row
            .get("venue")
            .and_then(Value::as_str)
            .context("missing venue")?;
        self.routes
            .iter()
            .find(|r| r.venue == venue && r.asset == asset)
            .with_context(|| format!("unmapped Mosaiq exposure {asset} on {venue}"))
    }
}
