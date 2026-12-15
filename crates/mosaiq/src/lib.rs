//! Mosaiq pooled perpetual execution for `NautilusTrader`. The public market data
//! clients retain their native instrument identifiers. One explicit execution
//! client owns the broker account and its cross-venue order routing.

mod config;
mod execution;
mod http;
mod matching;
mod orders;
pub mod paper;
mod reconcile;
mod reports;
mod websocket;

pub use config::{MosaiqExecutionClientConfig, Route};
pub use execution::{MosaiqExecutionClient, MosaiqExecutionClientFactory};

#[cfg(test)]
mod tests;

#[cfg(test)]
mod readonly;
