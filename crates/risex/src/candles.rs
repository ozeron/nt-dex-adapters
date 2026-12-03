//! Live closed bars polled from `RISEx` REST candles. A subscription starts with the first close
//! after it and polls each close after a short grace, retrying while the venue has not yet
//! published it. Missed closes catch up in bounded pages. Intervals are epoch-aligned: `RISEx`
//! weeks start Thursday 00:00 UTC, which is the Unix epoch's weekday.

use std::{collections::HashMap, time::Duration};

use anyhow::Context;
use nautilus_common::{
    live::{get_runtime, sender::EventSender},
    messages::DataEvent,
};
use nautilus_core::time::get_atomic_clock_realtime;
use nautilus_model::{
    data::{BarType, Data},
    identifiers::InstrumentId,
};
use tokio::time::sleep;
use tokio_util::sync::CancellationToken;

use crate::{http::RisexHttpClient, parse::MarketSpec, rest::bar_interval};

const PUBLICATION_GRACE_NS: u64 = 2_000_000_000;
const LATE_RETRY_NS: u64 = 12_000_000_000;
const PAGE_INTERVALS: u64 = 100;

#[derive(Debug, Default)]
pub(crate) struct CandleSubscriptions {
    active: HashMap<BarType, CancellationToken>,
}

impl CandleSubscriptions {
    pub(crate) fn subscribe(
        &mut self,
        types: &[BarType],
        specs: &HashMap<InstrumentId, MarketSpec>,
        http: &RisexHttpClient,
        sender: &EventSender<DataEvent>,
        session: &CancellationToken,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(!types.is_empty(), "empty RISEx bar subscription");
        let mut requests = Vec::with_capacity(types.len());
        for &bar_type in types {
            let width = bar_interval(bar_type)?.width;
            let spec = *specs
                .get(&bar_type.instrument_id())
                .with_context(|| format!("unknown RISEx bar instrument for {bar_type}"))?;
            requests.push((bar_type, width, spec));
        }
        let now = clock_ns();
        for (bar_type, width, spec) in requests {
            self.active.entry(bar_type).or_insert_with(|| {
                let cancel = session.child_token();
                let stop = cancel.clone();
                let client = http.clone();
                let sender = sender.clone();
                let cursor = Cursor::new(now, width);
                get_runtime().spawn(async move {
                    tokio::select! {
                        biased;
                        () = stop.cancelled() => {}
                        () = poll(client, sender, spec, bar_type, cursor) => {}
                    }
                });
                cancel
            });
        }
        Ok(())
    }

    pub(crate) fn unsubscribe(&mut self, types: &[BarType]) {
        for ty in types {
            if let Some(cancel) = self.active.remove(ty) {
                cancel.cancel();
            }
        }
    }
}

fn clock_ns() -> u64 {
    get_atomic_clock_realtime().get_time_ns().as_u64()
}

#[derive(Debug)]
struct Cursor {
    width: u64,
    first: u64,
    due: u64,
}

impl Cursor {
    fn boundary(now: u64, width: u64) -> u64 {
        now.saturating_sub(now.checked_rem(width).unwrap_or_default())
    }

    fn new(now: u64, width: u64) -> Self {
        let first = Self::boundary(now, width).saturating_add(width);
        Self {
            width,
            first,
            due: first.saturating_add(PUBLICATION_GRACE_NS),
        }
    }

    fn window_end(&self, now: u64) -> u64 {
        let mature = now.saturating_sub(PUBLICATION_GRACE_NS);
        let close = Self::boundary(mature, self.width);
        close.min(
            self.first
                .saturating_add(self.width.saturating_mul(PAGE_INTERVALS.saturating_sub(1))),
        )
    }

    fn advance(&mut self, end: u64, now: u64, last: Option<u64>) {
        if let Some(last) = last {
            self.first = self.first.max(last.saturating_add(self.width));
        }
        if self.first <= end && now < end.saturating_add(LATE_RETRY_NS) {
            self.due = end.saturating_add(LATE_RETRY_NS);
        } else {
            self.due = end
                .saturating_add(self.width)
                .saturating_add(PUBLICATION_GRACE_NS);
            self.first = self.first.max(end);
        }
    }
}

async fn poll(
    http: RisexHttpClient,
    sender: EventSender<DataEvent>,
    spec: MarketSpec,
    ty: BarType,
    mut cursor: Cursor,
) {
    let initial_retry = Duration::from_secs(2);
    let mut retry = initial_retry;
    loop {
        sleep(Duration::from_nanos(cursor.due.saturating_sub(clock_ns()))).await;
        let now = clock_ns();
        let end = cursor.window_end(now);
        if end < cursor.first {
            continue;
        }
        let result = http
            .bars(spec, ty, Some(cursor.first.into()), Some(end.into()), None)
            .await;
        match result {
            Ok(bars) => {
                let mut last = None;
                for bar in bars {
                    let close = bar.ts_event.as_u64();
                    if (cursor.first..=end).contains(&close)
                        && last.is_none_or(|prior| close > prior)
                    {
                        if sender.send(DataEvent::Data(Data::Bar(bar))).is_err() {
                            return;
                        }
                        last = Some(close);
                    }
                }
                cursor.advance(end, now, last);
                retry = initial_retry;
            }
            Err(error) => {
                log::warn!("RISEx closed bars for {ty}: {error:#}; retry in {retry:?}");
                sleep(retry).await;
                retry = retry.saturating_mul(2).min(Duration::from_secs(60));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    const MINUTE: u64 = 60_000_000_000;

    #[test]
    fn weekly_candles_close_on_thursday_utc() -> anyhow::Result<()> {
        use nautilus_core::datetime::iso8601_to_unix_nanos;
        let time = iso8601_to_unix_nanos("2026-11-28T18:00:00Z")?.as_u64();
        let thursday = iso8601_to_unix_nanos("2026-12-03T00:00:00Z")?.as_u64();
        let cursor = Cursor::new(time, 168 * crate::rest::HOUR);
        assert_eq!(cursor.first, thursday);
        assert_eq!(cursor.window_end(thursday + PUBLICATION_GRACE_NS), thursday);
        Ok(())
    }

    #[test]
    fn subscriptions_start_at_next_close_and_retry_delayed_bars() {
        let mut cursor = Cursor::new(MINUTE, MINUTE);
        assert_eq!(cursor.first, 2 * MINUTE);
        assert_eq!(
            cursor.window_end(2 * MINUTE + PUBLICATION_GRACE_NS - 1),
            MINUTE
        );
        let end = cursor.window_end(2 * MINUTE + PUBLICATION_GRACE_NS);
        cursor.advance(end, end + PUBLICATION_GRACE_NS, None);
        assert_eq!(cursor.first, end);
        assert_eq!(cursor.due, end + LATE_RETRY_NS);
        cursor.advance(end, end + LATE_RETRY_NS, Some(end));
        assert_eq!(cursor.first, 3 * MINUTE);
        assert_eq!(cursor.due, 3 * MINUTE + PUBLICATION_GRACE_NS);
    }

    #[test]
    fn missed_closes_catch_up_in_bounded_pages() {
        let mut cursor = Cursor::new(0, MINUTE);
        let now = 400 * MINUTE;
        let end = cursor.window_end(now);
        assert_eq!(end, PAGE_INTERVALS * MINUTE);
        cursor.advance(end, now, Some(end));
        assert_eq!(cursor.first, end + MINUTE);
        assert!(cursor.due <= now);
        assert_eq!(cursor.window_end(now), 2 * PAGE_INTERVALS * MINUTE);
    }
}
