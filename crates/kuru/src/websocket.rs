//! Public Kuru socket with per-stream cursors, immutable decoding specs and isolated recovery.
//! Books bootstrap on fresh subscriptions and resume sparse sequence chains on reconnects.
//! Rejected book state is invalidated before the restart limiter can fail. Output sequences
//! remain monotonic across snapshots, epochs and market address replacements.
//! Trades resume on the socket whenever a resume point exists: the last trade sequence, or a
//! floor taken from the same market's book frames. The gateway sends a block's book deltas
//! before its trades (all 1,682 cross-topic inversions in a 4-hour capture stayed inside one
//! block), so once a book delta of block B arrives, every trade of earlier blocks has been
//! delivered and the last book sequence of the previous block is a safe trade cursor. Replay
//! bursts after a resume are not assumed to keep that order, so the floor ignores book frames
//! until both subscriptions have been acknowledged on the socket for `FLOOR_SETTLE`, and then
//! counts only blocks that start after that point, in the trade view. Replay beyond the gateway's retention window answers `resync`. REST is used
//! only when no resume point exists (after a resync, an epoch change, or for a market without a
//! book stream): a separate task pages finalized fills from the coverage start with a two-second
//! overlap while only that market's trades wait; the reader keeps serving. Unseen fills are
//! published in event-time order and the stream resumes at the REST watermark. Tentative or
//! failed coverage is reported explicitly with market and interval. Live events keep receive
//! times. A backfill that finishes after its market's definition changed is discarded and
//! recovery starts again with the current definition.
//! ID-specific refusals quarantine only their key and request a catalog refresh. Publication
//! holds a definition read fence; replacement definitions hold the write fence. Receiver loss
//! cancels the shared session. Raw public-frame logging is opt-in.

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    time::Duration,
};

use anyhow::Context;
use futures_util::{SinkExt, StreamExt};
use nautilus_common::{live::sender::EventSender, messages::DataEvent};
use nautilus_core::{UnixNanos, time::get_atomic_clock_realtime};
use nautilus_model::{
    data::{Data, QuoteTick, TradeTick},
    enums::BookType,
    identifiers::InstrumentId,
    orderbook::OrderBook,
};
use nautilus_network::backoff::ExponentialBackoff;
use serde_json::{Value, json};
use tokio::{
    net::TcpStream,
    sync::{mpsc, watch},
    task::JoinHandle,
    time::{Instant, interval, sleep, timeout},
};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async, tungstenite::Message};
use tokio_util::sync::CancellationToken;

use crate::{
    common::{MarketSpec, Specs},
    config::{KuruDataClientConfig, KuruView},
    http::KuruHttpClient,
    parse::{self, Body, Control, Frame, TradeKey},
    sync::{Chain, DetailCursor, Seen, Sequencer, Step},
};

const MAX_RESYNCS: usize = 3;
const RESYNC_WINDOW: Duration = Duration::from_mins(1);
const STABLE_CONNECTION: Duration = Duration::from_secs(30);
const SEEN_TRADES: usize = 20_000;
const FLOOR_SETTLE: Duration = if cfg!(test) {
    Duration::from_millis(200)
} else {
    Duration::from_secs(5)
};

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(crate) enum Channel {
    Depth,
    Trades,
    Quotes,
    Detail,
}

impl Channel {
    fn topic(self, config: &KuruDataClientConfig) -> String {
        match self {
            Self::Depth => format!("l2Delta@{}", config.view.suffix()),
            Self::Trades => format!("trades@{}", config.trade_view.suffix()),
            Self::Detail => format!("l2Book@{}@300", config.view.suffix()),
            Self::Quotes => format!("bbo@{}@{}", config.view.suffix(), config.bbo_interval_ms),
        }
    }

    fn view(self, config: &KuruDataClientConfig) -> KuruView {
        if self == Self::Trades {
            config.trade_view
        } else {
            config.view
        }
    }

    fn from_topic(topic: &str) -> Option<Self> {
        match topic.split('@').next()? {
            "l2Delta" => Some(Self::Depth),
            "trades" => Some(Self::Trades),
            "bbo" => Some(Self::Quotes),
            "l2Book" => Some(Self::Detail),
            _ => None,
        }
    }
}

pub(crate) type Demand = BTreeMap<(Channel, InstrumentId), u64>;
type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;
type Key = (Channel, InstrumentId);

#[derive(Debug, Default)]
pub(crate) struct Refresh {
    pub changed: Vec<InstrumentId>,
}

pub(crate) struct Feed {
    pub config: KuruDataClientConfig,
    pub http: KuruHttpClient,
    pub specs: Specs,
    pub sender: EventSender<DataEvent>,
    pub cancel: CancellationToken,
}

#[derive(Debug)]
enum Effect {
    Publish(Data),
    Restart(Key, String),
    Reseed(Key, String),
    Resume(Key, String),
    Quarantine(Key, String),
    TradesLive(Key),
}

type Backfill = (Vec<(TradeKey, TradeTick)>, (u64, u64));

#[derive(Debug)]
struct Recovered {
    key: Key,
    spec: MarketSpec,
    result: anyhow::Result<Backfill>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Mark {
    epoch: u64,
    block: u64,
    last: u64,
    done: Option<(u64, u64)>,
}

fn resume_point(cursor: Option<(u64, u64)>, floor: Option<(u64, u64)>) -> Option<(u64, u64)> {
    match (cursor, floor) {
        (Some(cursor), Some(floor)) => Some(cursor.max(floor)),
        (cursor, floor) => cursor.or(floor),
    }
}

#[derive(Debug)]
struct State {
    cursor: Option<(u64, u64)>,
    published: Option<(u64, u64)>,
    book: Option<OrderBook>,
    sequencer: Sequencer,
    seen: Seen,
    quote: Option<QuoteTick>,
    allow_rewind: bool,
    address: Option<crate::common::Address>,
    started: bool,
    covered_from: UnixNanos,
    floor: Option<(u64, u64)>,
    armed_at: Option<Instant>,
    floor_after: Option<u64>,
}

impl State {
    fn new() -> Self {
        Self {
            cursor: None,
            published: None,
            book: None,
            sequencer: Sequencer::default(),
            seen: Seen::new(SEEN_TRADES),
            quote: None,
            allow_rewind: false,
            address: None,
            started: false,
            covered_from: now(),
            floor: None,
            armed_at: None,
            floor_after: None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
    Ack,
    Snapshot,
    Live,
}

#[derive(Debug)]
struct Sub {
    key: Key,
    phase: Phase,
    resumed: bool,
    since: Instant,
    chain: Chain,
    spec: MarketSpec,
}

impl Sub {
    fn validate_view(&self, frame: &Frame, config: &KuruDataClientConfig) -> anyhow::Result<()> {
        anyhow::ensure!(
            frame.view == self.key.0.view(config)
                || (self.key.0 == Channel::Depth
                    && config.view != KuruView::Finalized
                    && self.phase == Phase::Snapshot
                    && frame.view == KuruView::Finalized
                    && matches!(frame.body, Body::Book(_))),
            "frame view differs from subscription"
        );
        Ok(())
    }
}

#[derive(Debug, Default)]
struct Connection {
    subs: HashMap<u64, Sub>,
    ids: HashMap<Key, u64>,
    resyncs: HashMap<Key, Vec<Instant>>,
    refused: HashMap<Key, (Instant, u32)>,
    pending: HashMap<Key, JoinHandle<()>>,
    recovered: Option<mpsc::UnboundedSender<Recovered>>,
}

impl Drop for Connection {
    fn drop(&mut self) {
        for task in self.pending.values() {
            task.abort();
        }
    }
}

impl Connection {
    fn overdue(&self, io_timeout: Duration) -> Option<(Key, Phase)> {
        self.subs
            .values()
            .find(|sub| sub.phase != Phase::Live && sub.since.elapsed() > io_timeout)
            .map(|sub| (sub.key, sub.phase))
    }
}

#[derive(Debug, Default)]
pub(crate) struct Streams {
    states: BTreeMap<Key, State>,
    active: BTreeMap<Key, u64>,
    next_id: u64,
    books: HashSet<InstrumentId>,
    details: HashSet<InstrumentId>,
    detail_cursors: BTreeMap<InstrumentId, DetailCursor>,
    marks: BTreeMap<InstrumentId, Mark>,
}

fn now() -> UnixNanos {
    get_atomic_clock_realtime().get_time_ns()
}

impl Feed {
    fn spec(&self, id: InstrumentId) -> anyhow::Result<MarketSpec> {
        self.specs
            .get(id.symbol.as_str())?
            .with_context(|| format!("unknown Kuru instrument {id}"))
    }

    fn emit(&self, data: Data) -> anyhow::Result<()> {
        self.sender.send(DataEvent::Data(data)).map_err(|_| {
            self.cancel.cancel();
            anyhow::anyhow!("Kuru data receiver closed")
        })
    }

    fn wanted(&self, demand: &Demand) -> anyhow::Result<BTreeMap<Key, u64>> {
        self.specs.read(|specs| {
            demand
                .iter()
                .filter(|((_, id), _)| specs.contains_key(id.symbol.as_str()))
                .map(|(&key, &generation)| (key, generation))
                .collect()
        })
    }

    async fn open(&self) -> anyhow::Result<Socket> {
        Ok(timeout(
            Duration::from_secs(self.config.io_timeout_secs),
            connect_async(&self.config.url_ws),
        )
        .await??
        .0)
    }

    pub(crate) async fn connect_and_run(
        self,
        rx: watch::Receiver<Demand>,
        refresh: mpsc::UnboundedReceiver<Refresh>,
    ) -> anyhow::Result<impl Future<Output = ()> + Send> {
        let first = self.open().await?;
        Ok(self.run(Some(first), rx, refresh))
    }

    pub(crate) async fn run(
        self,
        first: Option<Socket>,
        mut rx: watch::Receiver<Demand>,
        mut refresh: mpsc::UnboundedReceiver<Refresh>,
    ) {
        let backoff = ExponentialBackoff::new(
            Duration::from_secs(1),
            Duration::from_secs(30),
            2.0,
            0,
            false,
        );
        let mut backoff = match backoff {
            Ok(backoff) => backoff,
            Err(error) => {
                log::error!("Kuru backoff: {error:#}");
                return;
            }
        };
        let mut socket = first;
        let mut streams = Streams::default();
        loop {
            if self.sender.is_closed() {
                self.cancel.cancel();
                break;
            }
            let started = Instant::now();
            let run = async {
                let connection = match socket.take() {
                    Some(s) => s,
                    None => self.open().await?,
                };
                self.serve(connection, &mut rx, &mut refresh, &mut streams)
                    .await
            };
            tokio::select! {
                () = self.cancel.cancelled() => break,
                result = run => match result {
                    Ok(()) => break,
                    Err(error) => log::warn!("Kuru public feed interrupted: {error:#}"),
                }
            }
            if started.elapsed() >= STABLE_CONNECTION {
                backoff.reset();
            }
            tokio::select! {
                () = self.cancel.cancelled() => break,
                () = sleep(backoff.next_duration()) => {}
            }
        }
    }

    async fn send(&self, ws: &mut Socket, frame: &Value) -> anyhow::Result<()> {
        timeout(
            Duration::from_secs(self.config.io_timeout_secs),
            ws.send(Message::text(frame.to_string())),
        )
        .await??;
        Ok(())
    }

    async fn unsubscribe(
        &self,
        ws: &mut Socket,
        key: Key,
        conn: &mut Connection,
    ) -> anyhow::Result<()> {
        if let Some(id) = conn.ids.remove(&key) {
            conn.subs.remove(&id);
            self.send(ws, &json!({"op": "unsub", "id": id})).await?;
        }
        Ok(())
    }

    async fn request(
        &self,
        ws: &mut Socket,
        key: Key,
        cursor: Option<(u64, u64)>,
        conn: &mut Connection,
        streams: &mut Streams,
    ) -> anyhow::Result<()> {
        self.unsubscribe(ws, key, conn).await?;
        let spec = self.spec(key.1)?;
        streams.next_id = streams.next_id.wrapping_add(1);
        let id = streams.next_id;
        let (topic, market) = (key.0.topic(&self.config), spec.address.to_string());
        let (frame, chain) = match cursor {
            Some((epoch, seq)) => (
                json!({"op": "sub", "id": id, "t": topic, "m": market, "feedEpoch": epoch, "seq": seq}),
                Chain::anchored(epoch, seq),
            ),
            None => (
                json!({"op": "sub", "id": id, "t": topic, "m": market}),
                Chain::open(),
            ),
        };
        let mut frame = frame;
        if key.0 == Channel::Detail {
            let object = frame
                .as_object_mut()
                .context("Kuru subscription is not an object")?;
            object.insert("e".to_owned(), json!(true));
            object.insert("n".to_owned(), json!(200));
        }
        conn.subs.insert(
            id,
            Sub {
                key,
                phase: Phase::Ack,
                resumed: cursor.is_some(),
                since: Instant::now(),
                chain,
                spec,
            },
        );
        conn.ids.insert(key, id);
        self.send(ws, &frame).await
    }

    async fn subscribe(
        &self,
        ws: &mut Socket,
        key: Key,
        conn: &mut Connection,
        streams: &mut Streams,
    ) -> anyhow::Result<()> {
        let spec = self.spec(key.1)?;
        let state = streams
            .states
            .get_mut(&key)
            .context("Kuru subscription without state")?;
        if state.address.is_some_and(|address| address != spec.address) {
            let sequencer = state.sequencer;
            *state = State::new();
            state.sequencer = sequencer;
            streams.marks.remove(&key.1);
            streams.detail_cursors.remove(&key.1);
        }
        state.address = Some(spec.address);
        if key.0 == Channel::Trades {
            state.armed_at = None;
            state.floor_after = None;
            state.cursor = resume_point(state.cursor, state.floor);
            if state.cursor.is_none() && state.started {
                if conn.pending.contains_key(&key) {
                    return Ok(());
                }
                if self.config.trade_view == KuruView::Finalized {
                    self.unsubscribe(ws, key, conn).await?;
                    let from = (state.covered_from.as_u64() / 1_000_000_000).saturating_sub(2);
                    let tx = conn.recovered.clone().context("Kuru recovery channel")?;
                    let http = self.http.clone();
                    let task = tokio::spawn(async move {
                        let result = backfill(&http, &spec, from).await;
                        let _ = tx.send(Recovered { key, spec, result });
                    });
                    conn.pending.insert(key, task);
                    return Ok(());
                }
                log::warn!(
                    "Kuru {} tentative trade coverage unproven for {}..{}",
                    spec.id,
                    state.covered_from,
                    now()
                );
            }
        }
        state.started = true;
        let cursor = if matches!(key.0, Channel::Quotes | Channel::Detail) {
            None
        } else {
            state.cursor
        };
        self.request(ws, key, cursor, conn, streams).await
    }

    async fn recovered(
        &self,
        ws: &mut Socket,
        done: Recovered,
        conn: &mut Connection,
        streams: &mut Streams,
    ) -> anyhow::Result<()> {
        let key = done.key;
        conn.pending.remove(&key);
        if !streams.active.contains_key(&key) || conn.ids.contains_key(&key) {
            return Ok(());
        }
        if self.spec(key.1)? != done.spec {
            return self.subscribe(ws, key, conn, streams).await;
        }
        let state = streams
            .states
            .get_mut(&key)
            .context("Kuru recovery without state")?;
        if state.cursor.is_none() {
            match done.result {
                Ok((trades, watermark)) => {
                    self.publish_backfill(&done.spec, state, trades)?;
                    state.cursor = Some(watermark);
                }
                Err(error) => log::warn!(
                    "Kuru {} trade coverage unproven for {}..{}: {error:#}",
                    done.spec.id,
                    state.covered_from,
                    now()
                ),
            }
        }
        let cursor = state.cursor;
        self.request(ws, key, cursor, conn, streams).await
    }

    fn publish_backfill(
        &self,
        spec: &MarketSpec,
        state: &mut State,
        trades: Vec<(TradeKey, TradeTick)>,
    ) -> anyhow::Result<()> {
        let received = now();
        self.specs.read(|current| -> anyhow::Result<()> {
            anyhow::ensure!(
                current.get(spec.id.symbol.as_str()) == Some(spec),
                "Kuru definition changed during recovery"
            );
            for (key, mut tick) in trades {
                if !state.seen.contains(key) {
                    tick.ts_init = received;
                    self.emit(Data::Trade(tick))?;
                    state.seen.insert(key);
                }
            }
            Ok(())
        })??;
        state.covered_from = received;
        Ok(())
    }

    async fn sync(
        &self,
        ws: &mut Socket,
        demand: &Demand,
        fresh: bool,
        conn: &mut Connection,
        streams: &mut Streams,
    ) -> anyhow::Result<()> {
        let mut wanted = self.wanted(demand)?;
        streams.books = wanted
            .keys()
            .filter(|(channel, _)| *channel == Channel::Depth)
            .map(|(_, id)| *id)
            .collect();
        streams.details = wanted
            .keys()
            .filter(|(channel, _)| *channel == Channel::Detail)
            .map(|(_, id)| *id)
            .collect();
        for &id in &streams.details {
            wanted.entry((Channel::Depth, id)).or_insert(0);
        }
        let stale: Vec<Key> = streams
            .active
            .iter()
            .filter(|&(key, generation)| wanted.get(key) != Some(generation))
            .map(|(key, _)| *key)
            .collect();
        for key in &stale {
            streams.states.remove(key);
            if key.0 == Channel::Detail {
                streams.detail_cursors.remove(&key.1);
            }
            if !fresh {
                self.unsubscribe(ws, *key, conn).await?;
            }
        }
        let added: Vec<Key> = wanted
            .iter()
            .filter(|&(key, generation)| fresh || streams.active.get(key) != Some(generation))
            .map(|(key, _)| *key)
            .collect();
        for &key in &added {
            streams.states.entry(key).or_insert_with(State::new);
        }
        streams.active = wanted;
        for key in added {
            self.subscribe(ws, key, conn, streams).await?;
        }
        Ok(())
    }

    async fn restart(
        &self,
        ws: &mut Socket,
        key: Key,
        reason: &str,
        fresh: bool,
        conn: &mut Connection,
        streams: &mut Streams,
    ) -> anyhow::Result<()> {
        if !streams.active.contains_key(&key) {
            return Ok(());
        }
        if fresh && let Some(state) = streams.states.get_mut(&key) {
            state.cursor = None;
            state.floor = None;
            state.book = None;
        }
        let recent = conn.resyncs.entry(key).or_default();
        recent.retain(|at| at.elapsed() < RESYNC_WINDOW);
        recent.push(Instant::now());
        anyhow::ensure!(
            recent.len() <= MAX_RESYNCS,
            "Kuru {:?} {} restarted {} times within a minute: {reason}",
            key.0,
            key.1,
            recent.len()
        );
        log::warn!(
            "Kuru {:?} {}: {reason}; {}",
            key.0,
            key.1,
            if fresh { "restarting" } else { "resuming" }
        );
        self.subscribe(ws, key, conn, streams).await
    }

    async fn effects(
        &self,
        ws: &mut Socket,
        effects: Vec<Effect>,
        conn: &mut Connection,
        streams: &mut Streams,
    ) -> anyhow::Result<()> {
        for effect in effects {
            match effect {
                Effect::Publish(data) => self.emit(data)?,
                Effect::Quarantine(key, reason) => {
                    log::warn!("Kuru {:?} {} quarantined: {reason}", key.0, key.1);
                    self.unsubscribe(ws, key, conn).await?;
                    let attempts = conn
                        .refused
                        .get(&key)
                        .map_or(0, |(_, attempts)| *attempts)
                        .saturating_add(1);
                    let delay = Duration::from_secs(2_u64.saturating_pow(attempts.min(5)));
                    let retry = Instant::now()
                        .checked_add(delay)
                        .context("retry deadline overflow")?;
                    conn.refused.insert(key, (retry, attempts));
                    self.specs.refresh_requested.notify_one();
                }
                Effect::Reseed(key, reason) => {
                    if key.0 == Channel::Depth
                        && self.config.view != KuruView::Finalized
                        && let Some(state) = streams.states.get_mut(&key)
                    {
                        state.allow_rewind = true;
                    }
                    if key.0 == Channel::Depth {
                        streams.detail_cursors.remove(&key.1);
                    }
                    self.restart(ws, key, &reason, true, conn, streams).await?;
                }
                Effect::Restart(key, reason) => {
                    self.restart(ws, key, &reason, true, conn, streams).await?;
                }
                Effect::Resume(key, reason) => {
                    self.restart(ws, key, &reason, false, conn, streams).await?;
                }
                Effect::TradesLive(key) => {
                    if let Some(state) = streams.states.get_mut(&key) {
                        state.armed_at = Some(Instant::now());
                        state.floor_after = None;
                    }
                }
            }
        }
        Ok(())
    }

    async fn serve(
        &self,
        mut ws: Socket,
        rx: &mut watch::Receiver<Demand>,
        refresh: &mut mpsc::UnboundedReceiver<Refresh>,
        streams: &mut Streams,
    ) -> anyhow::Result<()> {
        let io_timeout = Duration::from_secs(self.config.io_timeout_secs);
        let pong_timeout = Duration::from_secs(self.config.pong_timeout_secs);
        let mut ping = interval(Duration::from_secs(self.config.heartbeat_secs));
        ping.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut health = interval(Duration::from_secs(1));
        let deadline = sleep(pong_timeout);
        tokio::pin!(deadline);
        let mut awaiting_pong = false;
        let mut ping_id = 0_u64;
        let (recovered_tx, mut recovered_rx) = mpsc::unbounded_channel();
        let mut conn = Connection::default();
        conn.recovered = Some(recovered_tx);
        let mut changed = Vec::new();
        while let Ok(update) = refresh.try_recv() {
            changed.extend(update.changed);
        }
        for id in changed {
            if let Some(state) = streams.states.get_mut(&(Channel::Depth, id)) {
                state.cursor = None;
            }
        }
        let mut demand = rx.borrow_and_update().clone();
        self.sync(&mut ws, &demand, true, &mut conn, streams)
            .await?;
        loop {
            let mut effects = Vec::new();
            tokio::select! {
                change = rx.changed() => {
                    if change.is_err() {
                        return Ok(());
                    }
                    demand = rx.borrow_and_update().clone();
                    self.sync(&mut ws, &demand, false, &mut conn, streams).await?;
                }
                Some(update) = refresh.recv() => {
                    self.sync(&mut ws, &demand, false, &mut conn, streams).await?;
                    for id in update.changed {
                        for channel in [Channel::Depth, Channel::Trades, Channel::Quotes, Channel::Detail] {
                            if conn.ids.contains_key(&(channel, id)) {
                                let reason = "instrument definition changed".to_owned();
                                effects.push(if channel == Channel::Depth {
                                    Effect::Restart((channel, id), reason)
                                } else {
                                    Effect::Resume((channel, id), reason)
                                });
                            }
                        }
                    }
                }
                Some(done) = recovered_rx.recv() => {
                    self.recovered(&mut ws, done, &mut conn, streams).await?;
                }
                _ = health.tick() => {
                    if self.sender.is_closed() { self.cancel.cancel(); return Ok(()); }
                    let due: Vec<_> = conn.refused.iter().filter(|(key, (at, _))| *at <= Instant::now() && !conn.ids.contains_key(key) && streams.active.contains_key(key)).map(|(&key, _)| key).collect();
                    for key in due { self.subscribe(&mut ws, key, &mut conn, streams).await?; }
                    if let Some((key, phase)) = conn.overdue(io_timeout) {
                        anyhow::bail!("Kuru {phase:?} timeout for {:?} {}", key.0, key.1);
                    }
                }
                () = &mut deadline, if awaiting_pong => anyhow::bail!("Kuru heartbeat timeout"),
                _ = ping.tick(), if !awaiting_pong => {
                    ping_id = ping_id.wrapping_add(1);
                    timeout(io_timeout, ws.send(Message::Ping(ping_id.to_be_bytes().to_vec().into()))).await??;
                    deadline.as_mut().reset(Instant::now().checked_add(pong_timeout).context("invalid Pong deadline")?);
                    awaiting_pong = true;
                }
                incoming = ws.next() => {
                    match incoming.context("Kuru stream closed")?? {
                        Message::Binary(bytes) => effects = self.binary(&bytes, &mut conn, streams),
                        Message::Text(text) => effects = self.control(&text, &mut conn)?,
                        Message::Pong(payload) if payload.as_ref() == ping_id.to_be_bytes() => awaiting_pong = false,
                        Message::Close(frame) => anyhow::bail!("Kuru closed connection: {frame:?}"),
                        Message::Ping(_) => timeout(io_timeout, ws.flush()).await??,
                        _ => {}
                    }
                }
            }
            self.effects(&mut ws, effects, &mut conn, streams).await?;
        }
    }

    fn control(&self, text: &str, conn: &mut Connection) -> anyhow::Result<Vec<Effect>> {
        if self.config.debug_frames {
            log::debug!("Kuru raw: {text}");
        }
        Ok(match parse::control(text)? {
            Control::Ack { id, .. } => {
                if let Some(sub) = conn.subs.get_mut(&id)
                    && sub.phase == Phase::Ack
                {
                    sub.phase = if sub.key.0 == Channel::Depth && !sub.resumed {
                        Phase::Snapshot
                    } else {
                        Phase::Live
                    };
                    sub.since = Instant::now();
                    if sub.key.0 == Channel::Trades {
                        return Ok(vec![Effect::TradesLive(sub.key)]);
                    }
                }
                Vec::new()
            }
            Control::Pong => Vec::new(),
            Control::Error { id, code, message } => {
                let key = id.and_then(|id| conn.subs.get(&id)).map(|sub| sub.key);
                match key {
                    Some(key) if code == "feed_epoch_mismatch" => {
                        vec![Effect::Restart(
                            key,
                            format!("feed epoch changed: {message}"),
                        )]
                    }
                    Some(key) => vec![Effect::Quarantine(key, format!("{code}: {message}"))],
                    None if id.is_some() => Vec::new(),
                    None => anyhow::bail!("Kuru gateway error {code}: {message}"),
                }
            }
            Control::Resync { id, topic, market } => {
                let channel = Channel::from_topic(&topic);
                let instrument = match market {
                    Some(address) => self.specs.read(|specs| {
                        specs
                            .values()
                            .find(|spec| spec.address == address)
                            .map(|spec| spec.id)
                    })?,
                    None => None,
                };
                let key = match (channel, instrument) {
                    (Some(channel), Some(id)) => Some((channel, id)),
                    _ => id.and_then(|id| conn.subs.get(&id)).map(|sub| sub.key),
                };
                key.filter(|key| conn.ids.contains_key(key))
                    .map(|key| vec![Effect::Reseed(key, format!("gateway resync on {topic}"))])
                    .unwrap_or_default()
            }
            Control::Resub { id, reason } => conn
                .subs
                .get(&id)
                .map(|sub| vec![Effect::Resume(sub.key, format!("gateway resub ({reason})"))])
                .unwrap_or_default(),
        })
    }

    fn binary(&self, bytes: &[u8], conn: &mut Connection, streams: &mut Streams) -> Vec<Effect> {
        let received = now();
        if self.config.debug_frames {
            let hex = bytes.iter().fold(String::new(), |mut out, byte| {
                use std::fmt::Write as _;
                let _ = write!(out, "{byte:02x}");
                out
            });
            log::debug!("Kuru raw: {hex}");
        }
        let sub_id = bytes
            .get(..8)
            .and_then(|head| head.try_into().ok())
            .map(u64::from_be_bytes);
        let Some(sub) = sub_id.and_then(|id| conn.subs.get_mut(&id)) else {
            return Vec::new();
        };
        let key = sub.key;
        let result = self.specs.read(|current| {
            if current.get(key.1.symbol.as_str()) != Some(&sub.spec) {
                return Ok(Vec::new());
            }
            match self.apply(bytes, sub, received, streams) {
                Ok(effects) => {
                    let mut controls = Vec::new();
                    for effect in effects {
                        if let Effect::Publish(data) = effect {
                            self.emit(data)?;
                        } else {
                            controls.push(effect);
                        }
                    }
                    Ok(controls)
                }
                Err(error) => Ok(vec![Effect::Restart(
                    key,
                    format!("frame rejected: {error:#}"),
                )]),
            }
        });
        match result {
            Ok(Ok(effects)) => effects,
            Ok(Err(error)) | Err(error) => {
                log::warn!("Kuru publication failed: {error:#}");
                Vec::new()
            }
        }
    }

    fn apply(
        &self,
        bytes: &[u8],
        sub: &mut Sub,
        received: UnixNanos,
        streams: &mut Streams,
    ) -> anyhow::Result<Vec<Effect>> {
        let frame: Frame = parse::frame(bytes)?;
        let key = sub.key;
        let spec = sub.spec;
        sub.validate_view(&frame, &self.config)?;
        if matches!(frame.body, Body::Other(_)) {
            return Ok(Vec::new());
        }
        anyhow::ensure!(
            frame.market == Some(spec.address),
            "frame for another market"
        );
        let publish_book = streams.books.contains(&key.1);
        let detail = streams.details.contains(&key.1);
        let state = streams
            .states
            .get_mut(&key)
            .context("Kuru subscription without state")?;
        let Frame {
            view,
            epoch,
            seq,
            prev,
            block,
            details,
            body,
            ..
        } = frame;
        let at = Inbound {
            view,
            key,
            spec,
            epoch,
            seq,
            prev,
            received,
        };
        let detail_context = crate::level_detail::DetailContext {
            spec,
            sequence: seq,
            block,
            view: key.0.view(&self.config),
            snapshot: key.0 == Channel::Detail,
            received,
        };
        let is_delta = matches!(body, Body::Delta(_));
        let updates = match &body {
            Body::Delta(updates) => updates.as_slice(),
            _ => details.as_slice(),
        };
        let detail_data = if detail && matches!(key.0, Channel::Depth | Channel::Detail) {
            detail_context.data(updates)?
        } else {
            Vec::new()
        };
        let mut effects = match (key.0, body) {
            (_, Body::Lifecycle(event)) => Ok(at.lifecycle(&event, sub, state)),
            (Channel::Detail, Body::Book(snapshot)) => {
                if sub.phase != Phase::Live {
                    return Ok(Vec::new());
                }
                snapshot.deltas(&spec, seq, received)?;
                Ok(Vec::new())
            }
            (Channel::Depth, Body::Book(snapshot)) => at.snapshot(&snapshot, sub, state),
            (Channel::Depth, Body::Delta(updates)) => at.delta(&updates, sub, state),
            (Channel::Trades, Body::Trades(trades)) => at.trades(&trades, sub, state),
            (Channel::Quotes, Body::Bbo { bid, ask }) => at.bbo(bid, ask, sub, state),
            (channel, body) => anyhow::bail!("unexpected {body:?} on {channel:?}"),
        }?;
        let accepted = if key.0 == Channel::Depth {
            let accepted = state.cursor == Some((epoch, seq))
                && effects
                    .iter()
                    .any(|effect| matches!(effect, Effect::Publish(_)));
            if !publish_book {
                effects.retain(|effect| !matches!(effect, Effect::Publish(_)));
            }
            accepted
        } else {
            key.0 == Channel::Detail
        };
        if accepted
            && !detail_data.is_empty()
            && streams.detail_cursors.entry(key.1).or_default().accept(
                epoch,
                seq,
                key.0 == Channel::Detail,
            )
        {
            effects.extend(detail_data.into_iter().map(Effect::Publish));
        }
        if is_delta
            && state.cursor == Some((epoch, seq))
            && key.0 == Channel::Depth
            && view == self.config.trade_view
            && let Some((block, _)) = block
        {
            advance_floor(streams, key.1, (epoch, block, seq), sub.since);
        }
        Ok(effects)
    }
}

struct Inbound {
    view: KuruView,
    key: Key,
    spec: MarketSpec,
    epoch: u64,
    seq: u64,
    prev: Option<u64>,
    received: UnixNanos,
}

impl Inbound {
    fn lifecycle(&self, event: &parse::Lifecycle, sub: &mut Sub, state: &mut State) -> Vec<Effect> {
        if let Some(effects) = self.step(sub, state) {
            return effects;
        }
        state.cursor = Some((self.epoch, self.seq));
        if let Some(reason) = event.drop_reason {
            log::warn!(
                "Kuru {:?} {} branchDropped block {}: {reason}; published trades cannot be retracted",
                self.key.0,
                self.key.1,
                event.block
            );
            if crate::sync::restart_on_drop(self.key.0 == Channel::Depth, event.action) {
                return vec![Effect::Reseed(self.key, format!("branchDropped: {reason}"))];
            }
        }
        Vec::new()
    }

    fn step(&self, sub: &mut Sub, state: &State) -> Option<Vec<Effect>> {
        if sub.phase != Phase::Live {
            return Some(Vec::new());
        }
        match sub.chain.step(self.epoch, self.seq, self.prev) {
            Step::Duplicate => Some(Vec::new()),
            Step::Gap => Some(vec![gap(
                self.key,
                (self.epoch, self.seq, self.prev),
                state.cursor,
            )]),
            Step::Deliver => None,
        }
    }

    fn snapshot(
        &self,
        snapshot: &parse::Snapshot,
        sub: &mut Sub,
        state: &mut State,
    ) -> anyhow::Result<Vec<Effect>> {
        let (epoch, seq) = (self.epoch, self.seq);
        if sub.phase != Phase::Snapshot {
            return Ok(Vec::new());
        }
        let rewind = state.allow_rewind && self.view == KuruView::Finalized;
        if let Some((published_epoch, published)) = state.published
            && !rewind
            && published_epoch == epoch
            && seq < published
        {
            return Ok(vec![Effect::Restart(
                self.key,
                format!("snapshot {seq} is behind published {published}"),
            )]);
        }
        let sequence = state.sequencer.snapshot(epoch, seq);
        let deltas = snapshot.deltas(&self.spec, sequence, self.received)?;
        let mut book = OrderBook::new(self.spec.id, BookType::L2_MBP);
        book.apply_deltas(&deltas)?;
        state.book = Some(book);
        state.allow_rewind = false;
        state.cursor = Some((epoch, seq));
        state.published = state.cursor;
        sub.chain = Chain::anchored(epoch, seq);
        sub.phase = Phase::Live;
        Ok(vec![Effect::Publish(Data::from(deltas))])
    }

    fn delta(
        &self,
        updates: &[parse::Update],
        sub: &mut Sub,
        state: &mut State,
    ) -> anyhow::Result<Vec<Effect>> {
        if let Some(effects) = self.step(sub, state) {
            return Ok(effects);
        }
        let (epoch, seq) = (self.epoch, self.seq);
        let sequence = state.sequencer.map(epoch, seq);
        let Some(deltas) = parse::updates(updates, &self.spec, sequence, self.received)? else {
            state.cursor = Some((epoch, seq));
            return Ok(Vec::new());
        };
        let book = state.book.as_mut().context("Kuru delta without a book")?;
        book.apply_deltas(&deltas)?;
        if let (Some(bid), Some(ask)) = (book.best_bid_price(), book.best_ask_price())
            && bid >= ask
        {
            return Ok(vec![Effect::Restart(
                self.key,
                format!("delta {seq} would cross the book at {bid} >= {ask}"),
            )]);
        }
        state.cursor = Some((epoch, seq));
        state.published = state.cursor;
        Ok(vec![Effect::Publish(Data::from(deltas))])
    }

    fn trades(
        &self,
        trades: &[parse::WireTrade],
        sub: &mut Sub,
        state: &mut State,
    ) -> anyhow::Result<Vec<Effect>> {
        if let Some(effects) = self.step(sub, state) {
            return Ok(effects);
        }
        let mut ticks = Vec::new();
        for trade in trades {
            if !state.seen.contains(trade.key()) {
                ticks.push((trade.key(), trade.tick(&self.spec, self.received)?));
            }
        }
        let mut effects = Vec::with_capacity(ticks.len());
        for (trade, tick) in ticks {
            if state.seen.insert(trade) {
                effects.push(Effect::Publish(Data::Trade(tick)));
            }
        }
        state.cursor = Some((self.epoch, self.seq));
        state.covered_from = self.received;
        Ok(effects)
    }

    fn bbo(
        &self,
        bid: Option<parse::Level>,
        ask: Option<parse::Level>,
        sub: &Sub,
        state: &mut State,
    ) -> anyhow::Result<Vec<Effect>> {
        if sub.phase != Phase::Live {
            return Ok(Vec::new());
        }
        let Some(quote) = parse::quote(bid, ask, &self.spec, self.received)? else {
            return Ok(Vec::new());
        };
        let same = state.quote.is_some_and(|old| {
            old.bid_price == quote.bid_price
                && old.ask_price == quote.ask_price
                && old.bid_size == quote.bid_size
                && old.ask_size == quote.ask_size
        });
        state.quote = Some(quote);
        Ok(if same {
            Vec::new()
        } else {
            vec![Effect::Publish(Data::Quote(quote))]
        })
    }
}

fn advance_floor(
    streams: &mut Streams,
    id: InstrumentId,
    (epoch, block, seq): (u64, u64, u64),
    book_since: Instant,
) {
    let mark = streams.marks.entry(id).or_insert(Mark {
        epoch,
        block,
        last: seq,
        done: None,
    });
    if mark.epoch != epoch || block < mark.block {
        *mark = Mark {
            epoch,
            block,
            last: seq,
            done: None,
        };
    } else if block > mark.block {
        mark.done = Some((mark.block, mark.last));
        mark.block = block;
        mark.last = seq;
    } else {
        mark.last = mark.last.max(seq);
    }
    let mark = *mark;
    let Some(state) = streams.states.get_mut(&(Channel::Trades, id)) else {
        return;
    };
    let Some(armed_at) = state.armed_at else {
        return;
    };
    if armed_at.max(book_since).elapsed() < FLOOR_SETTLE {
        return;
    }
    let Some(after) = state.floor_after else {
        state.floor_after = Some(block);
        return;
    };
    if let Some((done_block, done_seq)) = mark.done
        && done_block > after
    {
        state.floor = resume_point(state.floor, Some((epoch, done_seq)));
    }
}

async fn backfill(http: &KuruHttpClient, spec: &MarketSpec, from: u64) -> anyhow::Result<Backfill> {
    let mut page = http.trades_page(spec, Some(from), None, 1000, None).await?;
    let watermark = page.cursor.context("REST trades lack coverage watermark")?;
    let mut trades = page.trades;
    let mut cursors = HashSet::new();
    while let Some(next) = page.next {
        anyhow::ensure!(
            cursors.insert(next.clone()),
            "REST recovery cursor repeated"
        );
        page = http
            .trades_page(spec, Some(from), None, 1000, Some(&next))
            .await?;
        trades.extend(page.trades);
    }
    trades.sort_by_key(|(_, tick)| tick.ts_event);
    Ok((trades, watermark))
}

fn gap(
    key: Key,
    (epoch, seq, prev): (u64, u64, Option<u64>),
    cursor: Option<(u64, u64)>,
) -> Effect {
    let reason = format!("epoch {epoch} seq {seq} prev {prev:?} does not follow {cursor:?}");
    if cursor.is_some_and(|(current, _)| current == epoch) {
        Effect::Resume(key, reason)
    } else {
        Effect::Restart(key, reason)
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod live_views;
