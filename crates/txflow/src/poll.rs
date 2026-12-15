//! REST-polled live data. Instrument status comes from `perpMeta` with delisted rows every
//! `instrument_status_poll_secs`; a new subscription gets the current status at once and later
//! polls publish changes only. A market missing from `perpMeta` is not available for trading.
//! Live bars come from `candleSnapshot`: a subscription starts with the interval forming when it
//! was accepted, and each interval is read two seconds after it closes. A failed read, or one that
//! does not yet hold the closed interval, is retried after five seconds. A missing candle, whether
//! a later one arrived or the page was empty, is waited for three times before it is skipped with
//! a warning. Each subscription carries a generation, so one removed and added again starts over.
//! The generation and the session's cancellation are checked before each status or bar is
//! published, so a subscription removed during a long catch-up stops at the next item.

use std::{
    collections::{BTreeMap, HashMap},
    time::Duration,
};

use nautilus_common::{live::sender::EventSender, messages::DataEvent};
use nautilus_core::{UnixNanos, time::get_atomic_clock_realtime};
use nautilus_model::{
    data::{Bar, BarType, Data, InstrumentStatus},
    enums::MarketStatusAction,
    identifiers::InstrumentId,
};
use tokio::{
    sync::watch,
    time::{Instant, interval},
};
use tokio_util::sync::CancellationToken;

use crate::{
    common::Stamps,
    http::TxflowHttpClient,
    parse::{TickSpec, candle_interval},
};

const BAR_DELAY_MS: u64 = 2_000;
const RETRY: Duration = Duration::from_secs(5);
const GAP_TRIES: u8 = 3;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct BarSub {
    pub(crate) generation: u64,
    pub(crate) first_open: u64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Polls {
    pub(crate) status: BTreeMap<InstrumentId, u64>,
    pub(crate) bars: BTreeMap<BarType, BarSub>,
}

impl Polls {
    fn current_bar(&self, bar_type: BarType, generation: u64) -> bool {
        self.bars
            .get(&bar_type)
            .is_some_and(|sub| sub.generation == generation)
    }
}

pub(crate) struct Poller {
    pub(crate) http: TxflowHttpClient,
    pub(crate) specs: HashMap<InstrumentId, TickSpec>,
    pub(crate) sender: EventSender<DataEvent>,
    pub(crate) status_every: Duration,
    pub(crate) stamps: Stamps,
    pub(crate) losses: crate::Quarantined,
}

struct BarMark {
    generation: u64,
    next_open: u64,
    retry_at: Option<Instant>,
    gap_tries: u8,
}

impl BarMark {
    fn new(sub: BarSub) -> Self {
        Self {
            generation: sub.generation,
            next_open: sub.first_open,
            retry_at: None,
            gap_tries: 0,
        }
    }
}

fn later(after: Duration) -> Instant {
    let now = Instant::now();
    now.checked_add(after).unwrap_or(now)
}

pub(crate) fn now_ms() -> u64 {
    get_atomic_clock_realtime().get_time_ns().as_u64() / 1_000_000
}

impl Poller {
    pub(crate) async fn run(self, mut rx: watch::Receiver<Polls>, cancel: CancellationToken) {
        let mut published: HashMap<InstrumentId, (u64, MarketStatusAction)> = HashMap::new();
        let mut status_due = Instant::now();
        let mut status_retry = Instant::now();
        let mut marks: HashMap<BarType, BarMark> = HashMap::new();
        let mut tick = interval(Duration::from_secs(1));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                () = cancel.cancelled() => return,
                changed = rx.changed() => if changed.is_err() { return },
                _ = tick.tick() => {}
            }
            if self.sender.is_closed() {
                return;
            }
            let polls = rx.borrow_and_update().clone();
            published.retain(|id, (generation, _)| polls.status.get(id) == Some(generation));
            let fresh = polls.status.keys().any(|id| !published.contains_key(id));
            let now = Instant::now();
            if !polls.status.is_empty() && (fresh || now >= status_due) && now >= status_retry {
                let reply = tokio::select! {
                    () = cancel.cancelled() => return,
                    reply = self.http.statuses() => reply,
                };
                match reply {
                    Ok(venue) => {
                        status_due = later(self.status_every);
                        self.publish_statuses(
                            &polls.status,
                            &venue,
                            &mut published,
                            |id, generation| {
                                !cancel.is_cancelled()
                                    && rx.borrow().status.get(&id) == Some(&generation)
                            },
                        );
                    }
                    Err(error) => {
                        status_retry = later(RETRY);
                        log::warn!("TxFlow instrument status poll failed: {error:#}");
                    }
                }
            }
            marks.retain(|&bar_type, mark| polls.current_bar(bar_type, mark.generation));
            for (&bar_type, &sub) in &polls.bars {
                marks.entry(bar_type).or_insert_with(|| BarMark::new(sub));
            }
            for (&bar_type, mark) in &mut marks {
                self.poll_bars(bar_type, mark, &rx, &cancel).await;
                if cancel.is_cancelled() {
                    return;
                }
            }
        }
    }

    async fn poll_bars(
        &self,
        bar_type: BarType,
        mark: &mut BarMark,
        rx: &watch::Receiver<Polls>,
        cancel: &CancellationToken,
    ) {
        let (Ok((_, length)), Some(&spec)) = (
            candle_interval(&bar_type),
            self.specs.get(&bar_type.instrument_id()),
        ) else {
            return;
        };
        let now = now_ms();
        let closed = mark.next_open.saturating_add(length);
        if now < closed.saturating_add(BAR_DELAY_MS)
            || mark.retry_at.is_some_and(|at| Instant::now() < at)
        {
            return;
        }
        let reply = tokio::select! {
            () = cancel.cancelled() => return,
            reply = self.http.bars(spec, bar_type, mark.next_open, now, true, None) => reply,
        };
        let bars = match reply {
            Ok(bars) => bars,
            Err(error) => {
                mark.retry_at = Some(later(RETRY));
                log::warn!("TxFlow bar poll for {bar_type} failed: {error:#}");
                return;
            }
        };
        let generation = mark.generation;
        self.advance(bar_type, mark, length, bars, || {
            !cancel.is_cancelled() && rx.borrow().current_bar(bar_type, generation)
        });
    }

    fn publish_statuses(
        &self,
        wanted: &BTreeMap<InstrumentId, u64>,
        venue: &HashMap<u64, MarketStatusAction>,
        published: &mut HashMap<InstrumentId, (u64, MarketStatusAction)>,
        still: impl Fn(InstrumentId, u64) -> bool,
    ) {
        let received = get_atomic_clock_realtime().get_time_ns();
        for (&id, &generation) in wanted {
            let action = self
                .specs
                .get(&id)
                .and_then(|spec| venue.get(&spec.index))
                .copied()
                .unwrap_or(MarketStatusAction::NotAvailableForTrading);
            if published.get(&id) == Some(&(generation, action)) || !still(id, generation) {
                continue;
            }
            published.insert(id, (generation, action));
            self.emit(Data::InstrumentStatus(status(id, action, received)));
        }
    }

    fn advance(
        &self,
        bar_type: BarType,
        mark: &mut BarMark,
        length: u64,
        bars: Vec<Bar>,
        still: impl Fn() -> bool,
    ) {
        let before = mark.next_open;
        let mut waiting = false;
        for bar in bars {
            let open = (bar.ts_event.as_u64() / 1_000_000).saturating_sub(length);
            if open < mark.next_open {
                continue;
            }
            if open > mark.next_open {
                if mark.gap_tries < GAP_TRIES {
                    mark.gap_tries = mark.gap_tries.saturating_add(1);
                    waiting = true;
                    break;
                }
                if self.losses.gap() {
                    log::warn!(
                        "TxFlow missing {bar_type} candle opening at {} ms",
                        mark.next_open
                    );
                }
            }
            if !still() {
                return;
            }
            mark.gap_tries = 0;
            mark.next_open = open.saturating_add(length);
            self.emit(Data::Bar(bar));
        }
        if mark.next_open == before && !waiting {
            if mark.gap_tries < GAP_TRIES {
                mark.gap_tries = mark.gap_tries.saturating_add(1);
            } else {
                if self.losses.gap() {
                    log::warn!(
                        "TxFlow missing {bar_type} candle opening at {} ms",
                        mark.next_open
                    );
                }
                mark.gap_tries = 0;
                mark.next_open = mark.next_open.saturating_add(length);
            }
        }
        mark.retry_at = (waiting || mark.next_open == before).then(|| later(RETRY));
    }

    fn emit(&self, data: Data) {
        if let Err(error) = self.sender.send(DataEvent::Data(self.stamps.data(data))) {
            self.losses.dropped();
            log::debug!("TxFlow poll result dropped: {error}");
        }
    }
}

fn status(id: InstrumentId, action: MarketStatusAction, received: UnixNanos) -> InstrumentStatus {
    let trading = action == MarketStatusAction::Trading;
    InstrumentStatus::new(
        id,
        action,
        received,
        received,
        None,
        None,
        Some(trading),
        Some(trading),
        None,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parse::interval_open;
    use anyhow::Context;
    use serde_json::json;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
        sync::mpsc,
        time::timeout,
    };

    async fn serve_info(
        listener: TcpListener,
        meta: String,
        candles: String,
    ) -> anyhow::Result<()> {
        loop {
            let (mut socket, _) = listener.accept().await?;
            let mut request = Vec::new();
            while !request.ends_with(b"}") {
                anyhow::ensure!(socket.read_buf(&mut request).await? > 0, "short request");
            }
            let text = String::from_utf8_lossy(&request);
            let body = if text.contains("perpMeta") {
                &meta
            } else {
                &candles
            };
            let reply = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            socket.write_all(reply.as_bytes()).await?;
        }
    }

    fn minute(base: u64, offset: u64, close: &str, volume: &str) -> serde_json::Value {
        let open = offset.saturating_mul(60_000).saturating_add(base);
        json!({"t":open,"T":open.saturating_add(59_999),"o":"10.0","h":"11.0","l":"9.0","c":close,"v":volume,
            "n":1,"s":"1","i":"1m"})
    }

    #[tokio::test]
    async fn status_is_sent_once_per_change_and_closed_bars_once() -> anyhow::Result<()> {
        let base = interval_open(now_ms(), 60_000) - 600_000;
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("../test_data/perpMeta.jsonl"))?;
        let mut meta: serde_json::Value =
            serde_json::from_str(fixture["raw"].as_str().context("raw")?)?;
        let rows = meta["data"]["universe"]
            .as_array_mut()
            .context("universe")?;
        let btc = rows
            .iter_mut()
            .find(|row| row["index"] == 1)
            .context("BTC row")?;
        btc["haltTrading"] = json!(true);
        let candles = json!({"success":true,"code":0,"data":[
            minute(base, 0, "10.5", "1.0"), minute(base, 1, "10.5", "0")]});
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("http://{}", listener.local_addr()?);
        let server = tokio::spawn(serve_info(listener, meta.to_string(), candles.to_string()));
        let id = crate::instrument_id("BTC-USDC")?;
        let spec = TickSpec {
            id,
            index: 1,
            tick: "0.1".parse().map_err(anyhow::Error::msg)?,
            lot: "0.0001".parse().map_err(anyhow::Error::msg)?,
        };
        let (tx, mut events) = mpsc::unbounded_channel();
        let poller = Poller {
            http: TxflowHttpClient::new(&url, 2)?,
            specs: HashMap::from([(id, spec)]),
            sender: EventSender::from(tx),
            status_every: Duration::from_millis(10),
            stamps: Stamps::default(),
            losses: crate::Quarantined::default(),
        };
        let bar_type: BarType = "BTC-USDC.TXFLOW-1-MINUTE-LAST-EXTERNAL"
            .parse()
            .map_err(anyhow::Error::msg)?;
        let sub = BarSub {
            generation: 1,
            first_open: base,
        };
        let cancel = CancellationToken::new();
        let (polls, rx) = watch::channel(Polls {
            bars: BTreeMap::from([(bar_type, sub)]),
            ..Polls::default()
        });
        let mut mark = BarMark::new(sub);
        poller.poll_bars(bar_type, &mut mark, &rx, &cancel).await;
        poller.poll_bars(bar_type, &mut mark, &rx, &cancel).await;
        assert_eq!(mark.next_open, base + 120_000);
        let mut closes = Vec::new();
        while let Ok(Some(DataEvent::Data(Data::Bar(bar)))) =
            timeout(Duration::from_millis(100), events.recv()).await
        {
            closes.push(bar.ts_event.as_u64() / 1_000_000 - base);
        }
        assert_eq!(closes, [60_000, 120_000]);

        polls.send_modify(|polls| {
            polls.bars.clear();
            polls.status.insert(id, 1);
        });
        let task = tokio::spawn(poller.run(rx, cancel.clone()));
        let Some(DataEvent::Data(Data::InstrumentStatus(status))) =
            timeout(Duration::from_secs(5), events.recv()).await?
        else {
            anyhow::bail!("missing status");
        };
        assert_eq!(status.action, MarketStatusAction::Halt);
        assert_eq!(status.is_trading, Some(false));
        assert!(
            timeout(Duration::from_millis(2_500), events.recv())
                .await
                .is_err()
        );
        cancel.cancel();
        task.await?;
        server.abort();
        Ok(())
    }

    #[tokio::test]
    async fn a_missing_candle_is_waited_for_before_it_is_skipped() -> anyhow::Result<()> {
        let base = interval_open(now_ms(), 60_000) - 600_000;
        let candles = json!({"success":true,"code":0,"data":[
            minute(base, 0, "10.5", "1.0"), minute(base, 2, "10.5", "0")]});
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("http://{}", listener.local_addr()?);
        let server = tokio::spawn(serve_info(listener, String::new(), candles.to_string()));
        let id = crate::instrument_id("BTC-USDC")?;
        let spec = TickSpec {
            id,
            index: 1,
            tick: "0.1".parse().map_err(anyhow::Error::msg)?,
            lot: "0.0001".parse().map_err(anyhow::Error::msg)?,
        };
        let (tx, mut events) = mpsc::unbounded_channel();
        let poller = Poller {
            http: TxflowHttpClient::new(&url, 2)?,
            specs: HashMap::from([(id, spec)]),
            sender: EventSender::from(tx),
            status_every: Duration::from_secs(60),
            stamps: Stamps::default(),
            losses: crate::Quarantined::default(),
        };
        let bar_type: BarType = "BTC-USDC.TXFLOW-1-MINUTE-LAST-EXTERNAL"
            .parse()
            .map_err(anyhow::Error::msg)?;
        let sub = BarSub {
            generation: 1,
            first_open: base,
        };
        let cancel = CancellationToken::new();
        let (polls, rx) = watch::channel(Polls {
            bars: BTreeMap::from([(bar_type, sub)]),
            ..Polls::default()
        });
        let mut mark = BarMark::new(sub);
        let mut opens = Vec::new();
        for _ in 0..=GAP_TRIES {
            mark.retry_at = None;
            poller.poll_bars(bar_type, &mut mark, &rx, &cancel).await;
            opens.push(mark.next_open);
        }
        assert_eq!(poller.losses.totals().gaps, 1);
        assert_eq!(opens, [60_000, 60_000, 60_000, 180_000].map(|o| base + o));
        let mut closes = Vec::new();
        while let Ok(Some(DataEvent::Data(Data::Bar(bar)))) =
            timeout(Duration::from_millis(100), events.recv()).await
        {
            closes.push(bar.ts_event.as_u64() / 1_000_000 - base);
        }
        assert_eq!(closes, [60_000, 180_000]);
        polls.send_modify(|polls| polls.bars.clear());
        mark.retry_at = None;
        mark.next_open = base;
        poller.poll_bars(bar_type, &mut mark, &rx, &cancel).await;
        assert!(
            timeout(Duration::from_millis(100), events.recv())
                .await
                .is_err()
        );
        server.abort();
        Ok(())
    }

    fn offline() -> anyhow::Result<(Poller, mpsc::UnboundedReceiver<DataEvent>, TickSpec)> {
        let spec = TickSpec {
            id: crate::instrument_id("BTC-USDC")?,
            index: 1,
            tick: "0.1".parse().map_err(anyhow::Error::msg)?,
            lot: "0.0001".parse().map_err(anyhow::Error::msg)?,
        };
        let (tx, events) = mpsc::unbounded_channel();
        let poller = Poller {
            http: TxflowHttpClient::new("http://127.0.0.1:9", 1)?,
            specs: HashMap::from([(spec.id, spec)]),
            sender: EventSender::from(tx),
            status_every: Duration::from_secs(60),
            stamps: Stamps::default(),
            losses: crate::Quarantined::default(),
        };
        Ok((poller, events, spec))
    }

    fn drain(events: &mut mpsc::UnboundedReceiver<DataEvent>) -> Vec<Data> {
        let mut out = Vec::new();
        while let Ok(DataEvent::Data(data)) = events.try_recv() {
            out.push(data);
        }
        out
    }

    #[test]
    fn a_subscription_removed_mid_catch_up_stops_at_the_next_bar() -> anyhow::Result<()> {
        let (poller, mut events, spec) = offline()?;
        let bar_type: BarType = "BTC-USDC.TXFLOW-1-MINUTE-LAST-EXTERNAL"
            .parse()
            .map_err(anyhow::Error::msg)?;
        let rows: Vec<_> = (0..5).map(|i| minute(0, i, "10.5", "1.0")).collect();
        let body = serde_json::to_vec(&json!({"success":true,"code":0,"data":rows}))?;
        let bars = crate::parse::bars(&body, spec, bar_type, UnixNanos::from(u64::MAX), None)?;
        let mut mark = BarMark::new(BarSub {
            generation: 1,
            first_open: 0,
        });
        let allowed = std::cell::Cell::new(2_u32);
        poller.advance(bar_type, &mut mark, 60_000, bars, || {
            let left = allowed.get();
            allowed.set(left.saturating_sub(1));
            left > 0
        });
        assert_eq!(drain(&mut events).len(), 2);
        assert_eq!(mark.next_open, 120_000);
        Ok(())
    }

    #[test]
    fn empty_candle_pages_are_waited_for_then_skipped() -> anyhow::Result<()> {
        let (poller, mut events, _) = offline()?;
        let bar_type: BarType = "BTC-USDC.TXFLOW-1-MINUTE-LAST-EXTERNAL"
            .parse()
            .map_err(anyhow::Error::msg)?;
        let mut mark = BarMark::new(BarSub {
            generation: 1,
            first_open: 60_000,
        });
        let mut opens = Vec::new();
        for _ in 0..=GAP_TRIES {
            poller.advance(bar_type, &mut mark, 60_000, Vec::new(), || true);
            opens.push(mark.next_open);
        }
        assert_eq!(poller.losses.totals().gaps, 1);
        assert_eq!(opens, [60_000, 60_000, 60_000, 120_000]);
        assert_eq!(drain(&mut events), Vec::<Data>::new());
        Ok(())
    }

    #[test]
    fn status_for_a_removed_subscription_is_not_published() -> anyhow::Result<()> {
        let (poller, mut events, spec) = offline()?;
        let eth = crate::instrument_id("ETH-USDC")?;
        let wanted = BTreeMap::from([(spec.id, 1), (eth, 2)]);
        let venue = HashMap::from([(1, MarketStatusAction::Halt)]);
        let mut published = HashMap::new();
        poller.publish_statuses(&wanted, &venue, &mut published, |id, _| id == spec.id);
        let ids: Vec<_> = drain(&mut events).iter().map(Data::instrument_id).collect();
        assert_eq!(ids, [spec.id]);
        assert!(!published.contains_key(&eth));
        Ok(())
    }
}
