//! REST-polled live data. Instrument status comes from `perpMeta` with delisted rows every
//! `instrument_status_poll_secs`; a new subscription gets the current status at once and later
//! polls publish changes only. A market missing from `perpMeta` is not available for trading.
//! Live bars come from `candleSnapshot`: a subscription starts with the interval forming at that
//! moment, and each interval is read two seconds after it closes. A failed read, or one that does
//! not yet hold the closed interval, is retried after five seconds.

use std::{
    collections::{BTreeSet, HashMap},
    time::Duration,
};

use nautilus_common::{live::sender::EventSender, messages::DataEvent};
use nautilus_core::{UnixNanos, time::get_atomic_clock_realtime};
use nautilus_model::{
    data::{BarType, Data, InstrumentStatus},
    enums::MarketStatusAction,
    identifiers::InstrumentId,
};
use tokio::{
    sync::watch,
    time::{Instant, interval},
};
use tokio_util::sync::CancellationToken;

use crate::{
    http::TxflowHttpClient,
    parse::{TickSpec, candle_interval, interval_open},
};

const BAR_DELAY_MS: u64 = 2_000;
const RETRY: Duration = Duration::from_secs(5);

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Polls {
    pub(crate) status: BTreeSet<InstrumentId>,
    pub(crate) bars: BTreeSet<BarType>,
}

pub(crate) struct Poller {
    pub(crate) http: TxflowHttpClient,
    pub(crate) specs: HashMap<InstrumentId, TickSpec>,
    pub(crate) sender: EventSender<DataEvent>,
    pub(crate) status_every: Duration,
}

#[derive(Default)]
struct BarMark {
    next_open: u64,
    retry_at: Option<Instant>,
}

fn later(after: Duration) -> Instant {
    let now = Instant::now();
    now.checked_add(after).unwrap_or(now)
}

fn now_ms() -> u64 {
    get_atomic_clock_realtime().get_time_ns().as_u64() / 1_000_000
}

impl Poller {
    pub(crate) async fn run(self, mut rx: watch::Receiver<Polls>, cancel: CancellationToken) {
        let mut published: HashMap<InstrumentId, MarketStatusAction> = HashMap::new();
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
            published.retain(|id, _| polls.status.contains(id));
            let fresh = polls.status.iter().any(|id| !published.contains_key(id));
            let now = Instant::now();
            if !polls.status.is_empty() && (fresh || now >= status_due) && now >= status_retry {
                match self.http.statuses().await {
                    Ok(venue) => {
                        status_due = later(self.status_every);
                        let received = get_atomic_clock_realtime().get_time_ns();
                        for &id in &polls.status {
                            let action = self
                                .specs
                                .get(&id)
                                .and_then(|spec| venue.get(&spec.index))
                                .copied()
                                .unwrap_or(MarketStatusAction::NotAvailableForTrading);
                            if published.insert(id, action) != Some(action) {
                                self.emit(Data::InstrumentStatus(status(id, action, received)));
                            }
                        }
                    }
                    Err(error) => {
                        status_retry = later(RETRY);
                        log::warn!("TxFlow instrument status poll failed: {error:#}");
                    }
                }
            }
            marks.retain(|bar_type, _| polls.bars.contains(bar_type));
            for &bar_type in &polls.bars {
                if marks.contains_key(&bar_type) {
                    continue;
                }
                if let Ok((_, length)) = candle_interval(&bar_type) {
                    let now = now_ms();
                    marks.insert(
                        bar_type,
                        BarMark {
                            next_open: interval_open(now, length),
                            retry_at: None,
                        },
                    );
                }
            }
            for (&bar_type, mark) in &mut marks {
                self.poll_bars(bar_type, mark).await;
            }
        }
    }

    async fn poll_bars(&self, bar_type: BarType, mark: &mut BarMark) {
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
        match self
            .http
            .bars(spec, bar_type, mark.next_open, now, true)
            .await
        {
            Ok(bars) => {
                let before = mark.next_open;
                for bar in bars {
                    let open = (bar.ts_event.as_u64() / 1_000_000).saturating_sub(length);
                    if open >= mark.next_open {
                        mark.next_open = open.saturating_add(length);
                        self.emit(Data::Bar(bar));
                    }
                }
                mark.retry_at = (mark.next_open == before).then(|| later(RETRY));
            }
            Err(error) => {
                mark.retry_at = Some(later(RETRY));
                log::warn!("TxFlow bar poll for {bar_type} failed: {error:#}");
            }
        }
    }

    fn emit(&self, data: Data) {
        if let Err(error) = self.sender.send(DataEvent::Data(data)) {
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

    #[tokio::test]
    async fn status_is_sent_once_per_change_and_closed_bars_once() -> anyhow::Result<()> {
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
            {"t":60_000,"T":119_999,"o":"10.0","h":"11.0","l":"9.0","c":"10.5","v":"1.0","n":2,"s":"1","i":"1m"},
            {"t":120_000,"T":179_999,"o":"10.5","h":"10.5","l":"10.5","c":"10.5","v":"0","n":0,"s":"1","i":"1m"}]});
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
        };
        let bar_type: BarType = "BTC-USDC.TXFLOW-1-MINUTE-LAST-EXTERNAL"
            .parse()
            .map_err(anyhow::Error::msg)?;
        let mut mark = BarMark {
            next_open: 60_000,
            retry_at: None,
        };
        poller.poll_bars(bar_type, &mut mark).await;
        poller.poll_bars(bar_type, &mut mark).await;
        assert_eq!(mark.next_open, 180_000);
        let mut closes = Vec::new();
        while let Ok(Some(DataEvent::Data(Data::Bar(bar)))) =
            timeout(Duration::from_millis(100), events.recv()).await
        {
            closes.push(bar.ts_event.as_u64() / 1_000_000);
        }
        assert_eq!(closes, [120_000, 180_000]);

        let cancel = CancellationToken::new();
        let (polls, rx) = watch::channel(Polls::default());
        let task = tokio::spawn(poller.run(rx, cancel.clone()));
        polls.send_modify(|polls| {
            polls.status.insert(id);
        });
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
}
