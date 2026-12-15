//! Poll closed REST bars from the first close after subscription. Each venue chooses its
//! calendar, whether intervals without trades can be absent, and how to fetch a page.
//! Retry missing closes before publishing later bars. If a contiguous range remains absent
//! after a second successful page, count it against the recording and resume at the next bar.
//! Unsubscribe waits for an in-progress dispatch, including during a catch-up page.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use anyhow::Context;
use nautilus_common::{
    live::{get_runtime, sender::EventSender},
    messages::DataEvent,
};
use nautilus_core::{UnixNanos, time::get_atomic_clock_realtime};
use nautilus_model::{
    data::{Bar, BarType, Data},
    identifiers::InstrumentId,
};
use tokio::time::sleep;
use tokio_util::sync::CancellationToken;

use crate::quality::Quarantined;

const PUBLICATION_GRACE_NS: u64 = 2_000_000_000;
const LATE_RETRY_NS: u64 = 12_000_000_000;
const PAGE_INTERVALS: u64 = 100;

#[derive(Clone, Copy, Debug)]
pub struct Schedule {
    pub width_ns: u64,
    pub offset_ns: u64,
    pub sparse: bool,
}

impl Schedule {
    fn boundary(self, now: u64) -> u64 {
        let elapsed = now.saturating_sub(self.offset_ns);
        now.saturating_sub(elapsed.checked_rem(self.width_ns).unwrap_or_default())
    }

    pub fn next_close(self, now: u64) -> anyhow::Result<u64> {
        anyhow::ensure!(self.offset_ns < self.width_ns, "invalid candle interval");
        if now < self.offset_ns {
            return Ok(self.offset_ns);
        }
        self.boundary(now)
            .checked_add(self.width_ns)
            .context("candle close overflow")
    }
}

pub trait CandleSource: Clone + Send + 'static {
    type Spec: Copy + Send + 'static;

    fn schedule(ty: BarType) -> anyhow::Result<Schedule>;

    fn page(
        &self,
        spec: Self::Spec,
        ty: BarType,
        start: UnixNanos,
        end: UnixNanos,
    ) -> impl Future<Output = anyhow::Result<Vec<Bar>>> + Send;
}

#[derive(Debug)]
struct Subscription {
    stop: CancellationToken,
    sender: Mutex<EventSender<DataEvent>>,
}

impl Subscription {
    fn publish(&self, bar: Bar) -> bool {
        self.sender.lock().is_ok_and(|sender| {
            !self.stop.is_cancelled() && sender.send(DataEvent::Data(Data::Bar(bar))).is_ok()
        })
    }

    fn cancel(&self) {
        let _dispatch = self.sender.lock();
        self.stop.cancel();
    }
}

#[derive(Debug, Default)]
pub struct CandleSubscriptions {
    active: HashMap<BarType, Arc<Subscription>>,
}

impl Drop for CandleSubscriptions {
    fn drop(&mut self) {
        for sub in self.active.values() {
            sub.cancel();
        }
    }
}

impl CandleSubscriptions {
    pub fn subscribe<C: CandleSource>(
        &mut self,
        types: &[BarType],
        specs: &HashMap<InstrumentId, C::Spec>,
        http: &C,
        sender: &EventSender<DataEvent>,
        session: &CancellationToken,
        quality: &Quarantined,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(!types.is_empty(), "empty bar subscription");
        anyhow::ensure!(!session.is_cancelled(), "bar session disconnected");
        let now = clock_ns();
        let mut requests = Vec::with_capacity(types.len());
        for &ty in types {
            let cursor = Cursor::new(now, C::schedule(ty)?, quality.clone())?;
            let spec = *specs
                .get(&ty.instrument_id())
                .with_context(|| format!("unknown bar instrument for {ty}"))?;
            requests.push((ty, cursor, spec));
        }
        for (ty, cursor, spec) in requests {
            self.active.entry(ty).or_insert_with(|| {
                let sub = Arc::new(Subscription {
                    stop: session.child_token(),
                    sender: Mutex::new(sender.clone()),
                });
                let task = Arc::clone(&sub);
                let client = http.clone();
                get_runtime().spawn(async move {
                    tokio::select! {
                        biased;
                        () = task.stop.cancelled() => {}
                        () = poll(client, &task, spec, ty, cursor) => {}
                    }
                });
                sub
            });
        }
        Ok(())
    }

    pub fn unsubscribe(&mut self, types: &[BarType]) {
        for ty in types {
            if let Some(sub) = self.active.remove(ty) {
                sub.cancel();
            }
        }
    }
}

fn clock_ns() -> u64 {
    get_atomic_clock_realtime().get_time_ns().as_u64()
}

#[derive(Debug)]
struct Cursor {
    schedule: Schedule,
    first: u64,
    due: u64,
    retry_end: Option<u64>,
    quality: Quarantined,
}

impl Cursor {
    fn new(now: u64, schedule: Schedule, quality: Quarantined) -> anyhow::Result<Self> {
        let first = schedule.next_close(now)?;
        Ok(Self {
            schedule,
            first,
            due: first.saturating_add(PUBLICATION_GRACE_NS),
            retry_end: None,
            quality,
        })
    }

    fn window_end(&self, now: u64) -> u64 {
        if let Some(end) = self.retry_end {
            return end;
        }
        let mature = now.saturating_sub(PUBLICATION_GRACE_NS);
        let close = self.schedule.boundary(mature);
        close.min(
            self.first.saturating_add(
                self.schedule
                    .width_ns
                    .saturating_mul(PAGE_INTERVALS.saturating_sub(1)),
            ),
        )
    }

    fn gap(&self, ty: BarType, end: u64) {
        if self.quality.gap() {
            log::warn!(
                "Missing closed bars for {ty} from {} through {end} after retry",
                self.first
            );
        }
    }

    fn publish_page(
        &mut self,
        ty: BarType,
        end: u64,
        now: u64,
        bars: Vec<Bar>,
        mut publish: impl FnMut(Bar) -> bool,
    ) -> anyhow::Result<bool> {
        for bar in bars {
            let close = bar.ts_event.as_u64();
            if !(self.first..=end).contains(&close) {
                continue;
            }
            anyhow::ensure!(
                bar.bar_type == ty && self.schedule.boundary(close) == close,
                "unexpected candle at {close}"
            );
            if !self.schedule.sparse && close != self.first {
                if self.retry_end.is_none() {
                    break;
                }
                self.gap(ty, close.saturating_sub(self.schedule.width_ns));
            }
            if !publish(bar) {
                return Ok(false);
            }
            self.first = close.saturating_add(self.schedule.width_ns);
        }

        let next = end.saturating_add(self.schedule.width_ns);
        if self.first <= end {
            let retry = end.saturating_add(LATE_RETRY_NS);
            if now < retry || (!self.schedule.sparse && self.retry_end.is_none()) {
                self.retry_end = Some(end);
                self.due = if now < retry {
                    retry
                } else {
                    now.saturating_add(PUBLICATION_GRACE_NS)
                };
                return Ok(true);
            }
            if self.schedule.sparse {
                self.first = end;
            } else {
                self.gap(ty, end);
                self.first = next;
            }
        }
        self.retry_end = None;
        self.due = next.saturating_add(PUBLICATION_GRACE_NS);
        Ok(true)
    }
}

async fn poll<C: CandleSource>(
    http: C,
    sub: &Subscription,
    spec: C::Spec,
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
            .page(spec, ty, cursor.first.into(), end.into())
            .await
            .and_then(|bars| cursor.publish_page(ty, end, now, bars, |bar| sub.publish(bar)));
        match result {
            Ok(false) => return,
            Ok(true) => retry = initial_retry,
            Err(error) => {
                log::warn!("Closed bars for {ty}: {error:#}; retry in {retry:?}");
                sleep(retry).await;
                retry = retry.saturating_mul(2).min(Duration::from_secs(60));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nautilus_model::types::{Price, Quantity};
    use tokio::sync::mpsc;

    const MINUTE: u64 = 60_000_000_000;
    const CONTINUOUS: Schedule = Schedule {
        width_ns: MINUTE,
        offset_ns: 0,
        sparse: false,
    };

    fn bar_type() -> anyhow::Result<BarType> {
        Ok("BTC.TEST-1-MINUTE-LAST-EXTERNAL".parse()?)
    }

    fn bar(close: u64) -> anyhow::Result<Bar> {
        let px = Price::from("12.34");
        Bar::new_checked(
            bar_type()?,
            px,
            px,
            px,
            px,
            Quantity::from("1.2"),
            close.into(),
            (500 * MINUTE).into(),
        )
    }

    #[test]
    fn waits_for_next_close_and_retries_a_late_page_without_retiming() -> anyhow::Result<()> {
        let mut cursor = Cursor::new(MINUTE, CONTINUOUS, Quarantined::default())?;
        let ty = bar_type()?;
        assert_eq!(cursor.first, 2 * MINUTE);
        assert_eq!(
            cursor.window_end(2 * MINUTE + PUBLICATION_GRACE_NS - 1),
            MINUTE
        );
        let end = cursor.window_end(2 * MINUTE + PUBLICATION_GRACE_NS);
        assert_eq!(end, 2 * MINUTE);
        cursor.publish_page(ty, end, cursor.due, Vec::new(), |_| false)?;
        assert_eq!(cursor.first, end);
        assert_eq!(cursor.due, end + LATE_RETRY_NS);
        let late = bar(end)?;
        let mut delivered = Vec::new();
        cursor.publish_page(
            ty,
            end,
            cursor.due,
            vec![bar(MINUTE)?, late, late, bar(3 * MINUTE)?],
            |row| {
                delivered.push(row);
                true
            },
        )?;
        assert_eq!(delivered, [late]);
        assert_eq!(
            delivered.first().map(|row| row.ts_init),
            Some((500 * MINUTE).into())
        );
        assert_eq!(cursor.first, 3 * MINUTE);
        assert_eq!(cursor.due, 3 * MINUTE + PUBLICATION_GRACE_NS);
        Ok(())
    }

    #[test]
    fn bounded_catch_up_waits_at_an_interior_hole_then_resumes_in_order() -> anyhow::Result<()> {
        let ty = bar_type()?;
        let mut cursor = Cursor::new(0, CONTINUOUS, Quarantined::default())?;
        let now = 400 * MINUTE;
        let end = cursor.window_end(now);
        assert_eq!(end, PAGE_INTERVALS * MINUTE);
        let mut seen = Vec::new();
        let mut publish = |row: Bar| {
            seen.push(row.ts_event.as_u64());
            true
        };
        let early = vec![bar(MINUTE)?, bar(3 * MINUTE)?];
        assert!(cursor.publish_page(ty, end, now, early, &mut publish)?);
        assert_eq!(cursor.first, 2 * MINUTE);
        assert_eq!(cursor.window_end(cursor.due), end);
        assert_eq!(cursor.quality.count(), 0);
        let page = (1..=PAGE_INTERVALS)
            .map(|n| bar(n.saturating_mul(MINUTE)))
            .collect::<anyhow::Result<_>>()?;
        assert!(cursor.publish_page(ty, end, cursor.due, page, publish)?);
        assert_eq!(cursor.quality.count(), 0);
        assert_eq!(
            seen,
            (1..=PAGE_INTERVALS)
                .map(|n| n.saturating_mul(MINUTE))
                .collect::<Vec<_>>()
        );
        assert_eq!(cursor.first, end + MINUTE);
        assert!(cursor.due <= now);
        assert_eq!(cursor.window_end(now), 2 * PAGE_INTERVALS * MINUTE);
        Ok(())
    }

    #[test]
    fn unresolved_ranges_invalidate_the_run_without_blocking_future_bars() -> anyhow::Result<()> {
        let ty = bar_type()?;
        let quality = Quarantined::default();
        let mut cursor = Cursor::new(0, CONTINUOUS, quality.clone())?;
        let mut seen = Vec::new();
        let mut publish = |row: Bar| {
            seen.push(row.ts_event.as_u64());
            true
        };
        let end = 5 * MINUTE;
        let page = vec![bar(MINUTE)?, bar(4 * MINUTE)?];
        assert!(cursor.publish_page(
            ty,
            end,
            end + PUBLICATION_GRACE_NS,
            page.clone(),
            &mut publish
        )?);
        assert_eq!(cursor.first, 2 * MINUTE);
        assert_eq!(cursor.due, end + LATE_RETRY_NS);
        assert_eq!(quality.count(), 0);
        assert!(cursor.publish_page(ty, end, cursor.due, page, &mut publish)?);
        assert_eq!(quality.totals().gaps, 2);
        assert_eq!(cursor.first, 6 * MINUTE);
        assert_eq!(cursor.due, 6 * MINUTE + PUBLICATION_GRACE_NS);

        for _ in 0..2 {
            assert!(cursor.publish_page(ty, 6 * MINUTE, cursor.due, vec![], &mut publish)?);
        }
        assert_eq!(quality.totals().gaps, 3);
        assert!(cursor.publish_page(
            ty,
            7 * MINUTE,
            cursor.due,
            vec![bar(7 * MINUTE)?],
            publish
        )?);
        assert_eq!(seen, [MINUTE, 4 * MINUTE, 7 * MINUTE]);
        assert_eq!(cursor.first, 8 * MINUTE);
        Ok(())
    }

    #[test]
    fn sparse_intervals_need_no_invented_bars_but_must_align() -> anyhow::Result<()> {
        let ty = bar_type()?;
        let mut cursor = Cursor::new(
            0,
            Schedule {
                sparse: true,
                ..CONTINUOUS
            },
            Quarantined::default(),
        )?;
        let mut seen = Vec::new();
        let now = 400 * MINUTE;
        let end = cursor.window_end(now);
        assert!(
            cursor
                .publish_page(ty, end, now, vec![bar(MINUTE + 1)?], |_| true)
                .is_err()
        );
        assert_eq!(cursor.first, MINUTE);
        cursor.publish_page(ty, end, now, vec![bar(MINUTE)?, bar(3 * MINUTE)?], |row| {
            seen.push(row.ts_event.as_u64());
            true
        })?;
        assert_eq!(seen, [MINUTE, 3 * MINUTE]);
        assert_eq!(cursor.first, end);
        assert!(cursor.due <= now);
        let next = cursor.window_end(now);
        assert!(cursor.publish_page(ty, next, now, Vec::new(), |_| false)?);
        assert!(cursor.first > end);
        assert_eq!(cursor.quality.count(), 0);
        Ok(())
    }

    #[derive(Clone)]
    struct PendingSource;

    impl CandleSource for PendingSource {
        type Spec = InstrumentId;

        fn schedule(_ty: BarType) -> anyhow::Result<Schedule> {
            Ok(CONTINUOUS)
        }

        async fn page(
            &self,
            _spec: InstrumentId,
            _ty: BarType,
            _start: UnixNanos,
            _end: UnixNanos,
        ) -> anyhow::Result<Vec<Bar>> {
            std::future::pending().await
        }
    }

    #[test]
    fn subscriptions_validate_atomically_and_stop_mid_page() -> anyhow::Result<()> {
        let ty = bar_type()?;
        let other = "ETH.TEST-1-MINUTE-LAST-EXTERNAL".parse()?;
        let specs = HashMap::from([(ty.instrument_id(), ty.instrument_id())]);
        let (sender, mut rx) = mpsc::unbounded_channel();
        let sender = sender.into();
        let session = CancellationToken::new();
        let mut subs = CandleSubscriptions::default();
        let quality = Quarantined::default();
        assert!(
            subs.subscribe(
                &[ty, other],
                &specs,
                &PendingSource,
                &sender,
                &session,
                &quality
            )
            .is_err()
        );
        assert!(subs.active.is_empty());
        subs.subscribe(
            &[ty, ty],
            &specs,
            &PendingSource,
            &sender,
            &session,
            &quality,
        )?;
        assert_eq!(subs.active.len(), 1);
        let publisher = Arc::clone(subs.active.get(&ty).context("missing subscription")?);
        let mut cursor = Cursor::new(0, CONTINUOUS, Quarantined::default())?;
        let page = vec![bar(MINUTE)?, bar(2 * MINUTE)?, bar(3 * MINUTE)?];
        let keep_polling = cursor.publish_page(ty, 3 * MINUTE, 4 * MINUTE, page, |row| {
            let sent = publisher.publish(row);
            subs.unsubscribe(&[ty]);
            sent
        })?;
        assert!(!keep_polling);
        assert!(matches!(rx.try_recv()?, DataEvent::Data(Data::Bar(_))));
        assert!(rx.try_recv().is_err());
        assert_eq!(cursor.first, 2 * MINUTE);
        assert!(subs.active.is_empty());
        assert!(!session.is_cancelled());

        subs.subscribe(&[ty], &specs, &PendingSource, &sender, &session, &quality)?;
        let publisher = Arc::clone(subs.active.get(&ty).context("missing resubscription")?);
        drop(subs);
        assert!(!publisher.publish(bar(MINUTE)?));
        assert!(rx.try_recv().is_err());
        Ok(())
    }
}
