//! Live closed bars polled from `RISEx` REST candles. A subscription starts with the first close
//! after it and polls each close after a short grace, retrying while the venue has not yet
//! published it. Missed closes catch up in bounded pages. Intervals are epoch-aligned: `RISEx`
//! weeks start Thursday 00:00 UTC, which is the Unix epoch's weekday.

use anyhow::Context;
use nautilus_core::UnixNanos;
use nautilus_model::data::{Bar, BarType};
pub(crate) use nt_dex_support::candles::CandleSubscriptions;
use nt_dex_support::candles::{CandleSource, Schedule};

use crate::{http::RisexHttpClient, listings::Markets, parse::MarketSpec, rest::bar_interval};

#[derive(Clone, Debug)]
pub(crate) struct ClosedBars {
    pub http: RisexHttpClient,
    pub markets: tokio::sync::watch::Receiver<Markets>,
}

impl CandleSource for ClosedBars {
    type Spec = MarketSpec;

    fn schedule(ty: BarType) -> anyhow::Result<Schedule> {
        Ok(Schedule {
            width_ns: bar_interval(ty)?.width,
            offset_ns: 0,
            sparse: true,
        })
    }

    async fn page(
        &self,
        spec: Self::Spec,
        ty: BarType,
        start: UnixNanos,
        end: UnixNanos,
    ) -> anyhow::Result<Vec<Bar>> {
        let current = self
            .markets
            .borrow()
            .find(spec.id)
            .context("inactive RISEx bar instrument")?;
        let bars = self
            .http
            .bars(current, ty, Some(start), Some(end), None)
            .await?;
        anyhow::ensure!(
            self.markets
                .borrow()
                .find(spec.id)
                .is_some_and(|latest| latest.same_definition(&current)),
            "RISEx market changed during candle read for {ty}"
        );
        Ok(bars)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nautilus_core::datetime::iso8601_to_unix_nanos;

    #[test]
    fn weekly_candles_close_on_thursday_utc() -> anyhow::Result<()> {
        let ty = "BTC-PERP.RISEX-1-WEEK-LAST-EXTERNAL".parse()?;
        let schedule = ClosedBars::schedule(ty)?;
        let sunday = iso8601_to_unix_nanos("2026-11-29T23:59:59Z")?.as_u64();
        let close = iso8601_to_unix_nanos("2026-12-03T00:00:00Z")?.as_u64();
        assert_eq!(schedule.next_close(sunday)?, close);
        assert_eq!(
            schedule.next_close(close)?,
            close.saturating_add(schedule.width_ns)
        );
        assert!(schedule.sparse);
        Ok(())
    }
}
