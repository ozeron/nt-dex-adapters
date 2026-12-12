//! Test fixtures shared by the Kuru modules: captured rows from `test_data`, the captured market
//! specs, and encoders that build binary gateway frames for socket tests.

use std::path::Path;

use anyhow::Context;
use nautilus_core::UnixNanos;
use serde::Deserialize;

use crate::{
    common::MarketSpec,
    parse::{MarketsPage, markets as decode_markets},
};

#[derive(Deserialize)]
struct Capture {
    ts_recv_ns: u64,
    raw: Option<String>,
    raw_hex: Option<String>,
}

fn read(name: &str) -> anyhow::Result<Vec<Capture>> {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("test_data")
        .join(name);
    std::fs::read_to_string(&path)
        .with_context(|| format!("read {}", path.display()))?
        .lines()
        .map(|line| Ok(serde_json::from_str(line)?))
        .collect()
}

pub(crate) fn hex(text: &str) -> anyhow::Result<Vec<u8>> {
    anyhow::ensure!(text.len().is_multiple_of(2), "odd hex length");
    text.as_bytes()
        .as_chunks::<2>()
        .0
        .iter()
        .map(|pair| Ok(u8::from_str_radix(std::str::from_utf8(pair)?, 16)?))
        .collect()
}

pub(crate) fn binary(name: &str) -> anyhow::Result<Vec<(UnixNanos, Vec<u8>)>> {
    read(name)?
        .into_iter()
        .filter_map(|row| row.raw_hex.map(|raw| (row.ts_recv_ns, raw)))
        .map(|(at, raw)| Ok((UnixNanos::from(at), hex(&raw)?)))
        .collect()
}

pub(crate) fn text(name: &str) -> anyhow::Result<(UnixNanos, String)> {
    read(name)?
        .into_iter()
        .find_map(|row| row.raw.map(|raw| (UnixNanos::from(row.ts_recv_ns), raw)))
        .context("fixture has no text row")
}

pub(crate) fn markets() -> anyhow::Result<MarketsPage> {
    let (received, raw) = text("markets.jsonl")?;
    decode_markets(raw.as_bytes(), received)
}

pub(crate) fn spec(symbol: &str) -> anyhow::Result<MarketSpec> {
    markets()?
        .listings
        .into_iter()
        .find(|row| row.spec.id.symbol.as_str() == symbol)
        .map(|row| row.spec)
        .context("missing fixture market")
}

pub(crate) mod encode {
    use nautilus_model::enums::OrderSide;

    use crate::common::MarketSpec;

    fn header(sub: u64, kind: u8, flags: u8, epoch: u64, spec: &MarketSpec, seq: u64) -> Vec<u8> {
        let mut out = sub.to_be_bytes().to_vec();
        out.extend_from_slice(b"KXMD");
        out.extend_from_slice(&[1, kind, 3, flags]);
        out.extend_from_slice(&epoch.to_be_bytes());
        out.extend_from_slice(&spec.address.0);
        out.extend_from_slice(&seq.to_be_bytes());
        out
    }

    pub(crate) fn view(mut bytes: Vec<u8>, view: crate::config::KuruView) -> Vec<u8> {
        if let Some(value) = bytes.get_mut(14) {
            *value = view.wire();
        }
        bytes
    }

    pub(crate) fn lifecycle(
        sub: u64,
        epoch: u64,
        spec: &MarketSpec,
        seq: u64,
        prev: u64,
        action: u8,
        view_kind: crate::config::KuruView,
    ) -> Vec<u8> {
        let mut out = header(sub, 4, 0, epoch, spec, seq);
        out.extend_from_slice(&prev.to_be_bytes());
        out.extend_from_slice(&0_u64.to_be_bytes());
        out.extend_from_slice(&[action, 0, 0, 0]);
        out.extend_from_slice(&123_u64.to_be_bytes());
        out.extend_from_slice(&[1; 32]);
        out.extend_from_slice(&[0; 32]);
        out.extend_from_slice(&[u8::from(action == 5), 0, 0, 0]);
        out.extend_from_slice(&[0; 32]);
        view(out, view_kind)
    }

    pub(crate) fn extended_snapshot(
        sub: u64,
        spec: &MarketSpec,
        view_kind: crate::config::KuruView,
    ) -> Vec<u8> {
        let mut out = header(sub, 1, 2, 15, spec, 10);
        out.extend_from_slice(&[0; 8 + 8 + 32 + 8 + 4 + 13]);
        out.extend_from_slice(&1_u32.to_be_bytes());
        out.extend_from_slice(&0_u32.to_be_bytes());
        out.extend_from_slice(&14_400_000_i128.to_be_bytes());
        out.extend_from_slice(&1000_u128.to_be_bytes());
        out.extend_from_slice(&600_u128.to_be_bytes());
        out.extend_from_slice(&400_u128.to_be_bytes());
        out.extend_from_slice(&2_u32.to_be_bytes());
        view(out, view_kind)
    }

    fn side(side: OrderSide) -> u8 {
        if matches!(side, OrderSide::Sell) {
            2
        } else {
            1
        }
    }

    pub(crate) fn snapshot(
        sub: u64,
        epoch: u64,
        spec: &MarketSpec,
        seq: u64,
        bids: &[(i128, u128)],
        asks: &[(i128, u128)],
    ) -> Vec<u8> {
        let mut out = header(sub, 1, 1, epoch, spec, seq);
        out.extend_from_slice(&[0; 8 + 8 + 32 + 8 + 4 + 13]);
        for count in [bids.len(), asks.len()] {
            out.extend_from_slice(&u32::try_from(count).unwrap_or(u32::MAX).to_be_bytes());
        }
        for (price, size) in bids.iter().chain(asks) {
            out.extend_from_slice(&price.to_be_bytes());
            out.extend_from_slice(&size.to_be_bytes());
        }
        out
    }

    fn replayable(
        sub: u64,
        kind: u8,
        epoch: u64,
        spec: &MarketSpec,
        seq: u64,
        prev: u64,
        count: usize,
    ) -> Vec<u8> {
        let mut out = header(sub, kind, 0, epoch, spec, seq);
        out.extend_from_slice(&prev.to_be_bytes());
        out.extend_from_slice(&[0; 8 + 8 + 32]);
        out.extend_from_slice(&u32::try_from(count).unwrap_or(u32::MAX).to_be_bytes());
        out
    }

    pub(crate) fn delta(
        sub: u64,
        epoch: u64,
        spec: &MarketSpec,
        seq: u64,
        prev: u64,
        updates: &[(OrderSide, i64, u128)],
    ) -> Vec<u8> {
        let mut out = replayable(sub, 2, epoch, spec, seq, prev, updates.len());
        for &(order_side, price, size) in updates {
            out.push(side(order_side));
            out.extend_from_slice(&price.to_be_bytes());
            out.extend_from_slice(&size.to_be_bytes());
            out.extend_from_slice(&size.to_be_bytes());
            out.extend_from_slice(&0_u128.to_be_bytes());
            out.extend_from_slice(&1_u32.to_be_bytes());
        }
        out
    }

    pub(crate) fn trades(
        sub: u64,
        epoch: u64,
        spec: &MarketSpec,
        seq: u64,
        prev: u64,
        trades: &[(u64, u16, OrderSide, i64, u128, u64)],
    ) -> Vec<u8> {
        let mut out = replayable(sub, 3, epoch, spec, seq, prev, trades.len());
        for &(id, record, taker, price, size, time) in trades {
            out.extend_from_slice(&id.to_be_bytes());
            out.extend_from_slice(&record.to_be_bytes());
            out.push(side(taker));
            out.extend_from_slice(&price.to_be_bytes());
            out.extend_from_slice(&size.to_be_bytes());
            out.extend_from_slice(&time.to_be_bytes());
        }
        out
    }

    pub(crate) fn bbo(
        sub: u64,
        epoch: u64,
        spec: &MarketSpec,
        seq: u64,
        bid: Option<(i128, u128)>,
        ask: Option<(i128, u128)>,
    ) -> Vec<u8> {
        let mut out = header(sub, 5, 0, epoch, spec, seq);
        out.extend_from_slice(&[0; 8 + 8 + 32]);
        for level in [bid, ask] {
            let (present, (price, size)) = level.map_or((0, (0, 0)), |level| (1, level));
            out.push(present);
            out.extend_from_slice(&price.to_be_bytes());
            out.extend_from_slice(&size.to_be_bytes());
        }
        out
    }
}
