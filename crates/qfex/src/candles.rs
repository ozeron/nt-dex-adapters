//! Closed external bars use REST OHLCV. The MDS candle channel revises the open
//! candle and reports USD turnover, while Nautilus Bar volume is base quantity.
//! Active perpetuals trade around the clock. REST has no documented sparse-interval policy,
//! so retry absent closes and flag unresolved gaps without inventing zero-volume candles.

use nautilus_core::UnixNanos;
use nautilus_model::data::{Bar, BarType};
pub(crate) use nt_dex_support::candles::CandleSubscriptions;
use nt_dex_support::candles::{CandleSource, Schedule};

use crate::{
    http::QfexHttpClient,
    parse::TickSpec,
    rest::{HOUR, bar_interval},
};

impl CandleSource for QfexHttpClient {
    type Spec = TickSpec;

    fn schedule(ty: BarType) -> anyhow::Result<Schedule> {
        let (_, width_ns) = bar_interval(ty)?;
        let offset_ns = if width_ns == 168 * HOUR { 96 * HOUR } else { 0 };
        Ok(Schedule {
            width_ns,
            offset_ns,
            sparse: false,
        })
    }

    async fn page(
        &self,
        spec: Self::Spec,
        ty: BarType,
        start: UnixNanos,
        end: UnixNanos,
    ) -> anyhow::Result<Vec<Bar>> {
        self.bars(spec, ty, Some(start), Some(end), None).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nautilus_core::datetime::iso8601_to_unix_nanos;

    #[test]
    fn weekly_candles_close_on_monday_utc() -> anyhow::Result<()> {
        let ty = "US500-USD.QFEX-1-WEEK-LAST-EXTERNAL".parse()?;
        let schedule = QfexHttpClient::schedule(ty)?;
        let sunday = iso8601_to_unix_nanos("2026-11-29T23:59:59Z")?.as_u64();
        let close = iso8601_to_unix_nanos("2026-11-30T00:00:00Z")?.as_u64();
        assert_eq!(schedule.next_close(sunday)?, close);
        assert_eq!(
            schedule.next_close(close)?,
            close.saturating_add(schedule.width_ns)
        );
        assert!(!schedule.sparse);
        Ok(())
    }
}
