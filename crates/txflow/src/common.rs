//! Native market identity and timestamp conversion.
//! `Stamps` gives every published item a strictly increasing `ts_init`, at or after its receive
//! time, shared by the stream and the REST poller. One frame can yield several items with the
//! same receive time, and a catalog replay orders by `ts_init` alone, so without this a replay
//! could reorder items that were published in one order. `Quarantined` counts the venue messages
//! the stream dropped because they did not decode or fit their instrument; it is shared by every
//! clone of one config, so a recorder can fail a run that dropped any.

use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};

use anyhow::Context;
use nautilus_core::UnixNanos;
use nautilus_model::{
    data::Data,
    identifiers::{InstrumentId, Symbol, Venue},
};

pub const TXFLOW: &str = "TXFLOW";

pub use nt_dex_support::quality::Quarantined;

pub(crate) fn venue() -> Venue {
    Venue::new(TXFLOW)
}

pub fn instrument_id(name: &str) -> anyhow::Result<InstrumentId> {
    anyhow::ensure!(
        name.rsplit_once('-')
            .is_some_and(|(base, quote)| !base.is_empty() && !quote.is_empty())
            && name.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'-'),
        "invalid TxFlow perpetual name {name:?}"
    );
    Ok(InstrumentId::new(Symbol::new_checked(name)?, venue()))
}

pub(crate) fn millis(value: u64) -> anyhow::Result<UnixNanos> {
    value
        .checked_mul(1_000_000)
        .map(UnixNanos::from)
        .context("TxFlow timestamp overflow")
}

#[derive(Clone, Debug, Default)]
pub(crate) struct Stamps(Arc<AtomicU64>);

impl Stamps {
    pub(crate) fn next(&self, at: UnixNanos) -> UnixNanos {
        let at = at.as_u64();
        let step = |last: u64| at.max(last.saturating_add(1));
        let last = self
            .0
            .try_update(Ordering::AcqRel, Ordering::Acquire, |last| Some(step(last)))
            .unwrap_or_else(|last| last);
        step(last).into()
    }

    pub(crate) fn data(&self, mut data: Data) -> Data {
        match &mut data {
            Data::BookDeltas(batch) => {
                let ts = self.next(batch.ts_init);
                batch.ts_init = ts;
                for delta in &mut batch.deltas {
                    delta.ts_init = ts;
                }
            }
            Data::BookDepth(depth) => depth.ts_init = self.next(depth.ts_init),
            Data::Quote(quote) => quote.ts_init = self.next(quote.ts_init),
            Data::Trade(trade) => trade.ts_init = self.next(trade.ts_init),
            Data::Bar(bar) => bar.ts_init = self.next(bar.ts_init),
            Data::MarkPrice(mark) => mark.ts_init = self.next(mark.ts_init),
            Data::IndexPrice(index) => index.ts_init = self.next(index.ts_init),
            Data::FundingRate(funding) => funding.ts_init = self.next(funding.ts_init),
            Data::InstrumentStatus(status) => status.ts_init = self.next(status.ts_init),
            _ => {}
        }
        data
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nautilus_model::data::{HasTsInit, IndexPriceUpdate, MarkPriceUpdate};
    use nautilus_model::types::Price;

    #[test]
    fn one_frame_gets_distinct_increasing_stamps() -> anyhow::Result<()> {
        let stamps = Stamps::default();
        let (btc, eth) = (instrument_id("BTC-USDC")?, instrument_id("ETH-USDC")?);
        let at = UnixNanos::from(100);
        let frame = [
            Data::MarkPrice(MarkPriceUpdate::new(btc, Price::from("1"), at, at)),
            Data::IndexPrice(IndexPriceUpdate::new(btc, Price::from("1"), at, at)),
            Data::MarkPrice(MarkPriceUpdate::new(eth, Price::from("1"), at, at)),
            Data::IndexPrice(IndexPriceUpdate::new(eth, Price::from("1"), at, at)),
        ];
        let stamped: Vec<u64> = frame
            .into_iter()
            .map(|data| stamps.data(data).ts_init().as_u64())
            .collect();
        assert_eq!(stamped, [100, 101, 102, 103]);
        assert_eq!(stamps.next(500.into()), UnixNanos::from(500));
        assert_eq!(stamps.next(200.into()), UnixNanos::from(501));
        Ok(())
    }
}
