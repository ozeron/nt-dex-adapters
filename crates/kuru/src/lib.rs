//! Public Kuru Spot V2 (Monad) market data for `NautilusTrader`.

#[cfg(test)]
mod capture_replay;
mod common;
pub mod config;
pub mod data;
pub mod factories;
#[cfg(test)]
mod fixtures;
pub mod http;
pub mod level_detail;
pub mod parse;
mod sync;
mod websocket;

pub use common::{KURU, MarketSpec, instrument_id};
