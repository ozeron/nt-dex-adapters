//! Test fixtures shared by the GRVT modules: captured rows from `test_data` and instrument specs,
//! either decoded from the captured instrument listing or synthetic with a 0.1 tick.

use anyhow::Context;
use nautilus_core::UnixNanos;
use serde::Deserialize;

use crate::parse::{Listing, TickSpec, instruments};

#[derive(Deserialize)]
struct Capture {
    ts_recv_ns: u64,
    raw: String,
}

pub(crate) fn rows(text: &str) -> anyhow::Result<Vec<(UnixNanos, String)>> {
    text.lines()
        .map(|line| {
            let row: Capture = serde_json::from_str(line)?;
            Ok((UnixNanos::from(row.ts_recv_ns), row.raw))
        })
        .collect()
}

pub(crate) fn first(text: &str) -> anyhow::Result<(UnixNanos, String)> {
    rows(text)?.into_iter().next().context("empty fixture")
}

pub(crate) fn listings() -> anyhow::Result<Vec<Listing>> {
    let (received, raw) = first(include_str!("../test_data/all-instruments.jsonl"))?;
    instruments(raw.as_bytes(), received)
}

pub(crate) fn listing(symbol: &str) -> anyhow::Result<Listing> {
    listings()?
        .into_iter()
        .find(|listing| listing.spec.id.symbol.as_str() == symbol)
        .context("missing fixture instrument")
}

pub(crate) fn spec(symbol: &str) -> anyhow::Result<TickSpec> {
    Ok(listing(symbol)?.spec)
}

pub(crate) fn synthetic(symbol: &str) -> anyhow::Result<TickSpec> {
    Ok(TickSpec {
        id: crate::instrument_id(symbol)?,
        tick: "0.1".parse().map_err(anyhow::Error::msg)?,
        size: "0.000000001".parse().map_err(anyhow::Error::msg)?,
        min_size: "0.001".parse().map_err(anyhow::Error::msg)?,
        funding_minutes: Some(480),
    })
}
