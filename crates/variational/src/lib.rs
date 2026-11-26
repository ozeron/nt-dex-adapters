//! Variational Omni public market-data adapter for `NautilusTrader`.

mod common;
pub mod config;
pub mod data;
pub mod factories;
mod http;
pub mod parse;
mod websocket;

pub use common::{Market, VARIATIONAL};
