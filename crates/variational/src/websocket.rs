//! Guest /prices transport. One socket owns the live subscription set. The
//! server sends application heartbeats and can repeat a pricing timestamp.
//! A reconnect resends current demand and retains the per-market watermark.

use std::{collections::BTreeMap, time::Duration};

use anyhow::Context;
use futures_util::{SinkExt, StreamExt};
use nautilus_common::{live::sender::EventSender, messages::DataEvent};
use nautilus_core::{UnixNanos, time::get_atomic_clock_realtime};
use nautilus_model::data::Data;
use serde_json::json;
use tokio::{
    net::TcpStream,
    sync::watch,
    time::{Instant, sleep, sleep_until, timeout},
};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, connect_async_with_config,
    tungstenite::{
        Message,
        client::IntoClientRequest,
        http::{HeaderValue, header::ORIGIN},
        protocol::WebSocketConfig,
    },
};

use crate::{Market, common::Markets, config::VariationalDataClientConfig, parse::parse_ws_mark};

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

const IO_TIMEOUT: Duration = Duration::from_secs(5);
const INITIAL_BACKOFF: Duration = Duration::from_secs(1);
const MAX_BACKOFF: Duration = Duration::from_secs(30);

#[derive(Clone, Debug)]
pub(crate) struct PricesClient {
    url: String,
    timeout: Duration,
    debug_frames: bool,
    quarantined: nt_dex_support::quality::Quarantined,
}

#[derive(Debug)]
enum Exit {
    Idle,
    Stop,
}

impl PricesClient {
    pub(crate) fn new(config: &VariationalDataClientConfig) -> anyhow::Result<Self> {
        anyhow::ensure!(
            config.ws_timeout_secs > 0,
            "Omni WebSocket timeout must be positive"
        );
        Ok(Self {
            url: config.url_ws.clone(),
            timeout: Duration::from_secs(config.ws_timeout_secs),
            debug_frames: config.debug_frames,
            quarantined: config.quarantined.clone(),
        })
    }

    async fn open(&self) -> anyhow::Result<Socket> {
        let mut request = self.url.as_str().into_client_request()?;
        request.headers_mut().insert(
            ORIGIN,
            HeaderValue::from_static("https://omni.variational.io"),
        );
        let limits = WebSocketConfig::default()
            .max_message_size(Some(64 * 1024))
            .max_frame_size(Some(64 * 1024));
        let (socket, _) = timeout(
            self.timeout,
            connect_async_with_config(request, Some(limits), true),
        )
        .await
        .context("Omni WebSocket handshake timed out")??;
        Ok(socket)
    }

    pub(crate) async fn connect_and_run(
        self,
        demand: watch::Receiver<Markets>,
        sender: EventSender<DataEvent>,
    ) -> anyhow::Result<impl Future<Output = ()> + Send> {
        let socket = self.open().await.context("could not open Omni /prices")?;
        Ok(self.run(socket, demand, sender))
    }

    async fn run(
        self,
        first: Socket,
        mut demand: watch::Receiver<Markets>,
        sender: EventSender<DataEvent>,
    ) {
        let mut first = Some(first);
        let mut last = BTreeMap::new();
        let mut backoff = INITIAL_BACKOFF;
        while !sender.is_closed() {
            let socket = if let Some(socket) = first.take() {
                Ok(socket)
            } else {
                if demand
                    .wait_for(|markets| !markets.is_empty())
                    .await
                    .is_err()
                {
                    break;
                }
                self.open().await
            };
            let outcome = match socket {
                Ok(socket) => {
                    let started = Instant::now();
                    let result = self.serve(socket, &mut demand, &sender, &mut last).await;
                    if started.elapsed() >= self.timeout {
                        backoff = INITIAL_BACKOFF;
                    }
                    result
                }
                Err(error) => Err(error),
            };
            match outcome {
                Ok(Exit::Idle) => backoff = INITIAL_BACKOFF,
                Ok(Exit::Stop) => break,
                Err(error) => {
                    log::warn!("Omni /prices interrupted: {error:#}; retry in {backoff:?}");
                    sleep(backoff).await;
                    backoff = backoff.saturating_mul(2).min(MAX_BACKOFF);
                }
            }
        }
    }

    async fn serve(
        &self,
        mut socket: Socket,
        demand: &mut watch::Receiver<Markets>,
        sender: &EventSender<DataEvent>,
        last: &mut BTreeMap<Market, UnixNanos>,
    ) -> anyhow::Result<Exit> {
        let mut deadline = Instant::now()
            .checked_add(self.timeout)
            .context("Omni WebSocket timeout exceeds the clock range")?;
        let mut active = demand.borrow_and_update().clone();
        update_subscriptions(&mut socket, &Markets::new(), &active).await?;
        loop {
            let message = tokio::select! {
                biased;
                change = demand.changed() => {
                    if change.is_err() {
                        return Ok(Exit::Stop);
                    }
                    let desired = demand.borrow_and_update().clone();
                    if !active.is_empty() && desired.is_empty() {
                        let _ = timeout(IO_TIMEOUT, socket.close(None)).await;
                        return Ok(Exit::Idle);
                    }
                    update_subscriptions(&mut socket, &active, &desired).await?;
                    active = desired;
                    continue;
                }
                () = sleep_until(deadline) => anyhow::bail!("Omni WebSocket was idle for {:?}", self.timeout),
                message = socket.next() => message.context("Omni WebSocket closed")??,
            };
            let received = get_atomic_clock_realtime().get_time_ns();
            deadline = Instant::now()
                .checked_add(self.timeout)
                .context("Omni WebSocket timeout exceeds the clock range")?;
            if sender.is_closed() {
                return Ok(Exit::Stop);
            }
            let body = match message {
                Message::Text(body) => body,
                Message::Ping(_) => {
                    timeout(IO_TIMEOUT, socket.flush()).await??;
                    continue;
                }
                Message::Close(frame) => anyhow::bail!("Omni WebSocket closed: {frame:?}"),
                Message::Binary(_) | Message::Pong(_) | Message::Frame(_) => continue,
            };
            if self.debug_frames {
                log::debug!(
                    "Omni WS frame received_ns={} body={body}",
                    received.as_u64()
                );
            }
            if body.starts_with("unsupported instrument")
                || body.starts_with("invalid instrument")
                || body.starts_with("unknown path")
            {
                self.quarantined.add();
                log::error!("Omni /prices rejected the session");
                return Ok(Exit::Stop);
            }
            let (market, mark) = match parse_ws_mark(body.as_bytes(), received) {
                Ok(Some(parsed)) => parsed,
                Ok(None) => continue,
                Err(error) => {
                    if self.quarantined.add() {
                        log::warn!("Omni /prices frame rejected: {error}");
                    }
                    continue;
                }
            };
            let subscriptions = demand.borrow();
            if !active.contains(&market)
                || !subscriptions.contains(&market)
                || last
                    .get(&market)
                    .is_some_and(|previous| mark.ts_event <= *previous)
            {
                continue;
            }
            last.insert(market, mark.ts_event);
            if sender.send(DataEvent::Data(Data::MarkPrice(mark))).is_err() {
                return Ok(Exit::Stop);
            }
        }
    }
}

async fn update_subscriptions(
    socket: &mut Socket,
    active: &Markets,
    desired: &Markets,
) -> anyhow::Result<()> {
    for (action, markets) in [
        ("subscribe", desired.difference(active)),
        ("unsubscribe", active.difference(desired)),
    ] {
        let instruments: Vec<_> = markets.copied().map(Market::subscription).collect();
        if !instruments.is_empty() {
            let body = json!({"action": action, "instruments": instruments});
            timeout(IO_TIMEOUT, socket.send(Message::text(body.to_string())))
                .await
                .with_context(|| format!("Omni {action} write timed out"))??;
        }
    }
    Ok(())
}
