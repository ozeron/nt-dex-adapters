//! Single `TCP_NODELAY` socket with immediate dispatch and per-market trade recovery.
//! Depth subscriptions serialize each market's acknowledged operations.
//! Depth books are published as changed levels after a full snapshot; see `depth`.

mod depth;

use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    future::pending,
    time::Duration,
};

use anyhow::Context;
use futures_util::{SinkExt, StreamExt};
use nautilus_common::{live::sender::EventSender, messages::DataEvent};
use nautilus_core::{UUID4, UnixNanos, time::get_atomic_clock_realtime};
use nautilus_model::{
    data::{Data, TradeTick},
    identifiers::{InstrumentId, TradeId},
};
use serde::Serialize;
use tokio::{
    net::TcpStream,
    sync::watch,
    task::{AbortHandle, JoinSet},
    time::{Instant, MissedTickBehavior, interval, sleep, sleep_until, timeout},
};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, connect_async_with_config,
    tungstenite::{Message, protocol::WebSocketConfig},
};
use tokio_util::sync::CancellationToken;

use self::depth::{Books, DepthSubscriptions};
use crate::{
    config::OndoDataClientConfig,
    http::OndoHttpClient,
    parse::{Channel, Frame, FrameKind, TickSpec, WireBook, WireTrade},
};

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;
pub(crate) type Demand = BTreeMap<(Channel, InstrumentId), Option<DepthRequest>>;
type RecoveryResult = (InstrumentId, anyhow::Result<Vec<TradeTick>>);
const RECENT_TRADES: usize = 4_096;
const RECOVERY_BUFFER: usize = 8_192;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct DepthRequest {
    pub limit: u16,
    pub revision: UUID4,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Subscription<'a> {
    op: &'a str,
    channel: &'static str,
    markets: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    num_past_trades: Option<u8>,
    #[serde(skip_serializing_if = "Option::is_none")]
    limit: Option<u16>,
}

fn changed<'a>(
    current: &'a Demand,
    desired: &'a Demand,
) -> impl Iterator<Item = (Channel, InstrumentId, Option<u16>)> + 'a {
    current.keys().filter_map(move |&(channel, id)| {
        (channel != Channel::Depth && !desired.contains_key(&(channel, id)))
            .then_some((channel, id, None))
    })
}

#[derive(Debug, Default)]
struct TradeState {
    last: Option<TradeId>,
    recent: HashSet<TradeId>,
    fifo: VecDeque<TradeId>,
    needs_recovery: bool,
}

struct Recovery {
    task: AbortHandle,
    live: Vec<TradeTick>,
}

pub(crate) struct Stream {
    pub config: OndoDataClientConfig,
    pub http: OndoHttpClient,
    pub instruments: HashMap<String, TickSpec>,
    pub sender: EventSender<DataEvent>,
    pub cancel: CancellationToken,
}

impl Stream {
    pub(crate) async fn connect_and_run(
        self,
        demand: watch::Receiver<Demand>,
    ) -> anyhow::Result<impl Future<Output = ()> + Send> {
        let socket = self.open().await?;
        Ok(self.run(socket, demand))
    }

    async fn open(&self) -> anyhow::Result<Socket> {
        let config = WebSocketConfig::default()
            .max_message_size(Some(2 * 1024 * 1024))
            .max_frame_size(Some(2 * 1024 * 1024))
            .write_buffer_size(0);
        let (socket, _) = timeout(
            Duration::from_secs(self.config.io_timeout_secs),
            connect_async_with_config(self.config.url_ws.as_str(), Some(config), true),
        )
        .await
        .context("Ondo WebSocket handshake timed out")??;
        Ok(socket)
    }

    async fn run(self, first: Socket, mut demand: watch::Receiver<Demand>) {
        let mut socket = Some(first);
        let mut trades = HashMap::new();
        let mut books = Books::default();
        let mut backoff = Duration::from_millis(250);
        loop {
            if self.cancel.is_cancelled() || self.sender.is_closed() {
                break;
            }
            let next = if let Some(socket) = socket.take() {
                Ok(socket)
            } else {
                tokio::select! {
                    () = self.cancel.cancelled() => break,
                    result = self.open() => result,
                }
            };
            let result = match next {
                Ok(socket) => {
                    let opened = Instant::now();
                    let result = self
                        .serve(socket, &mut demand, &mut trades, &mut books)
                        .await;
                    if opened.elapsed() >= Duration::from_secs(self.config.heartbeat_secs) {
                        backoff = Duration::from_millis(250);
                    }
                    result
                }
                Err(error) => Err(error),
            };
            let Err(error) = result else { break };
            for state in trades.values_mut() {
                state.needs_recovery = state.last.is_some();
            }
            log::warn!("Ondo WebSocket interrupted: {error:#}; retry in {backoff:?}");
            tokio::select! {
                () = self.cancel.cancelled() => break,
                () = sleep(backoff) => {}
            }
            backoff = backoff.saturating_mul(2).min(Duration::from_secs(15));
        }
    }

    async fn serve(
        &self,
        mut socket: Socket,
        demand: &mut watch::Receiver<Demand>,
        trades: &mut HashMap<InstrumentId, TradeState>,
        books: &mut Books,
    ) -> anyhow::Result<()> {
        books.new_connection();
        let mut current = demand.borrow_and_update().clone();
        trades.retain(|id, _| current.contains_key(&(Channel::Trades, *id)));
        let mut depth = DepthSubscriptions::default();
        let mut recovery = Recoveries::default();
        let duration = Duration::from_secs(self.config.io_timeout_secs);
        self.change(&mut socket, "subscribe", changed(&current, &Demand::new()))
            .await?;
        let mut depth_deadline = self
            .sync_depth(&mut socket, &mut depth, &current, duration)
            .await?;
        let mut heartbeat = interval(Duration::from_secs(self.config.heartbeat_secs));
        heartbeat.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let mut pong_deadline = None;
        loop {
            tokio::select! {
                biased;
                () = self.cancel.cancelled() => {
                    let _ = timeout(Duration::from_secs(1), socket.close(None)).await;
                    return Ok(());
                }
                () = wait_deadline(depth_deadline) => anyhow::bail!("Ondo depth acknowledgement timed out"),
                notification = demand.changed() => {
                    if notification.is_err() {
                        return Ok(());
                    }
                    let desired = demand.borrow_and_update().clone();
                    for (channel, id, _) in changed(&current, &desired) {
                        if channel == Channel::Trades {
                            trades.remove(&id);
                            if let Some(pending) = recovery.pending.remove(&id) {
                                pending.task.abort();
                            }
                        }
                    }
                    self.change(&mut socket, "unsubscribe", changed(&current, &desired)).await?;
                    self.change(&mut socket, "subscribe", changed(&desired, &current)).await?;
                    current = desired;
                    depth_deadline = self.sync_depth(&mut socket, &mut depth, &current, duration).await?;
                }
                () = wait_deadline(pong_deadline) => anyhow::bail!("Ondo application pong timed out"),
                _ = heartbeat.tick(), if pong_deadline.is_none() => {
                    timeout(duration, socket.send(Message::text(r#"{"op":"ping"}"#))).await??;
                    pong_deadline = Some(Instant::now().checked_add(duration).context("Ondo pong deadline overflow")?);
                }
                event = recovery.tasks.join_next_with_id(), if !recovery.tasks.is_empty() => {
                    if let Some(Ok((task, (id, result)))) = event
                        && recovery.pending.get(&id).is_some_and(|pending| pending.task.id() == task)
                        && let Some(pending) = recovery.pending.remove(&id)
                        && let Some(state) = trades.get_mut(&id)
                    {
                        match result {
                            Ok(ticks) => {
                                for tick in ticks {
                                    self.publish_trade(tick, state)?;
                                }
                            }
                            Err(error) => { if self.config.quarantined.gap() { log::error!("Ondo trade coverage gap for {id}: {error:#}"); } },
                        }
                        for tick in pending.live {
                            self.publish_trade(tick, state)?;
                        }
                    }
                }
                message = socket.next() => {
                    let received = get_atomic_clock_realtime().get_time_ns();
                    if self.sender.is_closed() {
                        return Ok(());
                    }
                    match message.context("Ondo WebSocket closed")?? {
                        Message::Text(text) => {
                            if self.config.debug_frames {
                                log::debug!("Ondo WS received_ns={} body={text}", received.as_u64());
                            }
                            let frame: Frame<'_> = serde_json::from_slice(text.as_bytes()).inspect_err(|_| { self.config.quarantined.add(); })?;
                            match frame.kind {
                                FrameKind::Pong => pong_deadline = None,
                                FrameKind::Error => anyhow::bail!("Ondo control error: {:?}", frame.msg),
                                FrameKind::Update if frame.channel == Some(Channel::Depth) => self.update_depth(frame.data, received, &current, &mut depth, books).inspect_err(|_| { self.config.quarantined.add(); })?,
                                FrameKind::Update => self.update(&frame, received, &current, trades, &mut recovery).inspect_err(|_| { self.config.quarantined.add(); })?,
                                FrameKind::Subscribed | FrameKind::Unsubscribed
                                    if frame.channel == Some(Channel::Depth) =>
                                {
                                    self.apply_depth_ack(&frame, &mut depth)?;
                                    depth_deadline = self.sync_depth(&mut socket, &mut depth, &current, duration).await?;
                                }
                                FrameKind::Subscribed | FrameKind::Unsubscribed | FrameKind::Other => {}
                            }
                        }
                        Message::Ping(_) => timeout(duration, socket.flush()).await??,
                        Message::Close(frame) => anyhow::bail!("Ondo WebSocket closed: {frame:?}"),
                        Message::Binary(_) | Message::Pong(_) | Message::Frame(_) => {}
                    }
                }
            }
        }
    }

    async fn sync_depth(
        &self,
        socket: &mut Socket,
        depth: &mut DepthSubscriptions,
        current: &Demand,
        duration: Duration,
    ) -> anyhow::Result<Option<Instant>> {
        let deadline = Instant::now()
            .checked_add(duration)
            .context("Ondo depth acknowledgement deadline overflow")?;
        let changes = depth.reconcile(current, deadline);
        for (operation, markets) in [
            ("unsubscribe", changes.unsubscribe),
            ("subscribe", changes.subscribe),
        ] {
            self.change(
                socket,
                operation,
                markets
                    .into_iter()
                    .map(|(id, limit)| (Channel::Depth, id, Some(limit))),
            )
            .await?;
        }
        Ok(depth.deadline())
    }

    async fn change(
        &self,
        socket: &mut Socket,
        operation: &str,
        items: impl Iterator<Item = (Channel, InstrumentId, Option<u16>)> + Send,
    ) -> anyhow::Result<()> {
        let mut groups = BTreeMap::<_, Vec<_>>::new();
        for (channel, id, limit) in items {
            groups
                .entry((channel, limit))
                .or_default()
                .push(id.symbol.to_string());
        }
        for ((channel, limit), markets) in groups {
            let command = Subscription {
                op: operation,
                channel: channel.wire(),
                markets,
                num_past_trades: (channel == Channel::Trades && operation == "subscribe")
                    .then_some(0),
                limit,
            };
            timeout(
                Duration::from_secs(self.config.io_timeout_secs),
                socket.send(Message::text(serde_json::to_string(&command)?)),
            )
            .await??;
        }
        Ok(())
    }

    fn update(
        &self,
        frame: &Frame<'_>,
        received: UnixNanos,
        current: &Demand,
        trades: &mut HashMap<InstrumentId, TradeState>,
        recovery: &mut Recoveries,
    ) -> anyhow::Result<()> {
        let channel = frame.channel.context("Ondo update has no channel")?;
        let data = frame.data.context("Ondo update has no data")?;
        match channel {
            Channel::Trades => {
                let batch: Vec<WireTrade<'_>> = serde_json::from_str(data.get())?;
                for item in batch {
                    if let Some(&spec) = self.instruments.get(item.market)
                        && current.contains_key(&(channel, spec.id))
                    {
                        let tick = item.tick(spec, received)?;
                        self.trade(spec, tick, trades.entry(spec.id).or_default(), recovery)?;
                    }
                }
            }
            Channel::Quotes => {
                let books: Vec<WireBook<'_>> = serde_json::from_str(data.get())?;
                for item in books {
                    if let Some(&spec) = self.instruments.get(item.market)
                        && current.contains_key(&(channel, spec.id))
                        && let Some(quote) = item.quote(spec, received)?
                    {
                        self.publish(Data::Quote(quote))?;
                    }
                }
            }
            Channel::Depth | Channel::Other => {}
        }
        Ok(())
    }

    fn trade(
        &self,
        spec: TickSpec,
        tick: TradeTick,
        state: &mut TradeState,
        recovery: &mut Recoveries,
    ) -> anyhow::Result<()> {
        if state.recent.contains(&tick.trade_id) {
            return Ok(());
        }
        if let Some(pending) = recovery.pending.get_mut(&spec.id) {
            anyhow::ensure!(
                pending.live.len() < RECOVERY_BUFFER,
                "Ondo trade recovery buffer full for {}",
                spec.id
            );
            pending.live.push(tick);
            return Ok(());
        }
        if state.needs_recovery
            && let Some(anchor) = state.last
        {
            state.needs_recovery = false;
            let http = self.http.clone();
            let task = recovery
                .tasks
                .spawn(async move { (spec.id, http.recover(spec, anchor, tick).await) });
            recovery.pending.insert(
                spec.id,
                Recovery {
                    task,
                    live: vec![tick],
                },
            );
            return Ok(());
        }
        self.publish_trade(tick, state)
    }

    fn publish_trade(&self, tick: TradeTick, state: &mut TradeState) -> anyhow::Result<()> {
        if state.recent.insert(tick.trade_id) {
            self.publish(Data::Trade(tick))?;
            state.last = Some(tick.trade_id);
            state.fifo.push_back(tick.trade_id);
            if state.fifo.len() > RECENT_TRADES
                && let Some(id) = state.fifo.pop_front()
            {
                state.recent.remove(&id);
            }
        }
        Ok(())
    }

    fn publish(&self, data: Data) -> anyhow::Result<()> {
        self.sender
            .send(DataEvent::Data(data))
            .map_err(|_| anyhow::anyhow!("Ondo data receiver closed"))
    }
}

#[derive(Default)]
struct Recoveries {
    tasks: JoinSet<RecoveryResult>,
    pending: HashMap<InstrumentId, Recovery>,
}

async fn wait_deadline(deadline: Option<Instant>) {
    match deadline {
        Some(deadline) => sleep_until(deadline).await,
        None => pending().await,
    }
}
