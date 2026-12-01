//! Public GRVT market-data socket (`/ws/full`, JSON-RPC `subscribe`).
//!
//! Nautilus channels map onto four venue streams: depth to `v1.book.d@<rate>` (full-depth
//! snapshot, then deltas), trades to `v1.trade@<snapshot>`, quotes/mark/index to the raw
//! `v1.mini.d@0` and funding to `v1.ticker.d@1000`. Every subscribe asks for global sequence
//! numbers, and each selector only accepts the reply to its latest request id. That reply, and the
//! single book, mini or ticker snapshot, must arrive within the I/O timeout. A trade snapshot may
//! be paced over many seconds, so it only fails when no frame arrives for three I/O timeouts.
//! - Demand carries a generation per book and trade subscription. A release and re-request that
//!   coalesce into one demand change still unsubscribe and subscribe again, so the new subscriber
//!   starts from a snapshot and a trade stream starts a new watermark instead of replaying the
//!   unsubscribed interval. The same holds across a reconnect.
//! - A broken `prev_sequence_number` chain, a delta before the declared snapshot is complete, a
//!   book, mini, ticker or live trade payload that does not decode, a book batch that would leave
//!   the local book crossed, or a book snapshot anchored below the last published sequence
//!   resubscribes only that selector on the same socket, before anything from the rejected frame
//!   is published. Its next snapshot replaces the state (a book restarts with a Clear) and a trade
//!   snapshot recovers missed prints. Other selectors keep streaming. Every selector named in one
//!   reply is handled.
//! - A refresh hands the feed changed and delisted markets. The feed swaps the spec, publishes the
//!   new definition, then resubscribes that market; a delisted market is unsubscribed.
//! - More than `MAX_RESYNCS` resubscriptions of one selector within `RESYNC_WINDOW`, a missing
//!   reply or snapshot, a heartbeat timeout or a close reconnects with backoff and resubscribes
//!   everything.
//! - Trade snapshot prints are held until the snapshot completes. If it leaves a hole (see
//!   `TradeWatermark`), the hole is fetched from `trade_history` (up to `MAX_FILL` prints) and
//!   published first; snapshot and live prints wait until then, so trades stay in id order. A
//!   failed fill is logged and the held prints are published.
//! - A misfit trade snapshot payload is logged with its raw frame and dropped before it can move
//!   the trade watermark; it still counts toward the declared snapshot. Set `debug_frames` to log
//!   every raw frame.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    sync::{Arc, RwLock},
    time::Duration,
};

use anyhow::Context;
use futures_util::{SinkExt, StreamExt};
use nautilus_common::{live::sender::EventSender, messages::DataEvent};
use nautilus_core::{UnixNanos, time::get_atomic_clock_realtime};
use nautilus_model::{
    data::{Data, TradeTick},
    enums::BookType,
    identifiers::InstrumentId,
    orderbook::OrderBook,
};
use serde_json::json;
use tokio::{
    net::TcpStream,
    sync::{mpsc, watch},
    time::{Instant, interval, sleep, timeout},
};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async, tungstenite::Message};
use tokio_util::sync::CancellationToken;

use crate::{
    config::GrvtDataClientConfig,
    http::GrvtHttpClient,
    parse::{
        self, Channel, Frame, Funding, Listing, Stream, SubscribeResult, TickSpec, TopOfBook,
        TradeKey, WireBook, WireTrade,
    },
    sync::{Selector, Step, TradeHole, TradeWatermark},
};

const MAX_RESYNCS: usize = 3;
const RESYNC_WINDOW: Duration = Duration::from_mins(1);
const TRADE_SNAPSHOT_IDLE_FACTOR: u32 = 3;
const MAX_FILL: usize = 50_000;

pub(crate) type Demand = BTreeMap<(Channel, InstrumentId), u64>;
pub(crate) type Specs = Arc<RwLock<HashMap<String, TickSpec>>>;
type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;
type Wire = BTreeSet<(Stream, InstrumentId, u64)>;
type Key = (Stream, String);

#[derive(Debug, Default)]
pub(crate) struct Refresh {
    pub changed: Vec<Listing>,
    pub removed: Vec<InstrumentId>,
}

pub(crate) struct Feed {
    pub config: GrvtDataClientConfig,
    pub http: GrvtHttpClient,
    pub instruments: Specs,
    pub sender: EventSender<DataEvent>,
    pub cancel: CancellationToken,
}

#[derive(Debug, Default)]
struct Trades {
    generation: u64,
    watermark: TradeWatermark,
    held: Vec<TradeTick>,
    filling: bool,
}

impl Trades {
    fn completed(&mut self, id: InstrumentId) -> (Vec<TradeTick>, Option<TradeHole>) {
        let hole = self.watermark.complete();
        if self.filling {
            if let Some(hole) = hole {
                log::warn!("GRVT {id} trade hole {hole:?} opened during a fill is not recovered");
            }
            return (Vec::new(), None);
        }
        if hole.is_some() {
            self.filling = true;
            return (Vec::new(), hole);
        }
        (std::mem::take(&mut self.held), None)
    }
}

struct Fill {
    id: InstrumentId,
    generation: u64,
    hole: TradeHole,
    rows: anyhow::Result<Vec<TradeTick>>,
}

struct Continuity {
    trades: HashMap<InstrumentId, Trades>,
    books: HashMap<InstrumentId, u64>,
    released: Vec<TradeTick>,
    holes: Vec<(InstrumentId, u64, TradeHole)>,
    fills: (mpsc::UnboundedSender<Fill>, mpsc::UnboundedReceiver<Fill>),
}

impl Default for Continuity {
    fn default() -> Self {
        Self {
            trades: HashMap::new(),
            books: HashMap::new(),
            released: Vec::new(),
            holes: Vec::new(),
            fills: mpsc::unbounded_channel(),
        }
    }
}

impl Continuity {
    fn filled(&mut self, fill: Fill) {
        let Fill {
            id,
            generation,
            hole,
            rows,
        } = fill;
        let Some(trades) = self
            .trades
            .get_mut(&id)
            .filter(|trades| trades.generation == generation && trades.filling)
        else {
            return;
        };
        trades.filling = false;
        let received = get_atomic_clock_realtime().get_time_ns();
        match rows {
            Ok(rows) => {
                if rows.len() >= MAX_FILL {
                    log::warn!("GRVT {id} trade hole {hole:?} exceeds {MAX_FILL} trades");
                }
                let mut missed: Vec<(TradeKey, TradeTick)> = rows
                    .into_iter()
                    .filter_map(|mut tick| {
                        let key = parse::trade_key(tick.trade_id.as_str()).ok()?;
                        tick.ts_init = received;
                        hole.contains(key, tick.ts_event).then_some((key, tick))
                    })
                    .collect();
                missed.sort_by_key(|(key, _)| *key);
                missed.dedup_by_key(|(key, _)| *key);
                log::info!(
                    "GRVT {id} recovered {} trades from trade_history",
                    missed.len()
                );
                self.released
                    .extend(missed.into_iter().map(|(_, tick)| tick));
            }
            Err(error) => {
                log::warn!("GRVT {id} trade hole {hole:?} not filled: {error:#}");
            }
        }
        let trades = self
            .trades
            .get_mut(&id)
            .map(|t| std::mem::take(&mut t.held));
        self.released.extend(trades.into_iter().flatten());
    }

    fn complete_trades(&mut self, id: InstrumentId) {
        let trades = self.trades.entry(id).or_default();
        let (released, hole) = trades.completed(id);
        self.released.extend(released);
        if let Some(hole) = hole {
            self.holes.push((id, trades.generation, hole));
        }
    }
}

#[derive(Default)]
struct Connection {
    request: u64,
    selectors: HashMap<Key, Selector>,
    pending: HashMap<Key, Instant>,
    resyncs: HashMap<Key, Vec<Instant>>,
    tops: HashMap<InstrumentId, TopOfBook>,
    funding: HashMap<InstrumentId, Funding>,
    books: HashMap<InstrumentId, OrderBook>,
}

struct Resync {
    key: Key,
    id: InstrumentId,
    reason: String,
}

struct Update<'a> {
    stream: Stream,
    feed: &'a str,
    snapshot: Option<bool>,
    sequence: u64,
    spec: TickSpec,
    received: UnixNanos,
}

fn wire(demand: &Demand, known: impl Fn(InstrumentId) -> bool) -> Wire {
    let mut wire = BTreeMap::<(Stream, InstrumentId), u64>::new();
    for (&(channel, id), &generation) in demand {
        if !known(id) {
            continue;
        }
        let generation = match channel {
            Channel::Depth | Channel::Trades => generation,
            _ => 0,
        };
        let slot = wire.entry((channel.stream(), id)).or_default();
        *slot = (*slot).max(generation);
    }
    wire.into_iter()
        .map(|((stream, id), generation)| (stream, id, generation))
        .collect()
}

impl Connection {
    fn next_request(&mut self) -> u64 {
        self.request = self.request.wrapping_add(1);
        self.request
    }

    fn requested(
        &mut self,
        key: &Key,
        request: u64,
        continuity: &mut Continuity,
        (id, generation): (InstrumentId, Option<u64>),
    ) {
        self.selectors
            .entry(key.clone())
            .or_default()
            .requested(request);
        self.pending.insert(key.clone(), Instant::now());
        if key.0 == Stream::Trade {
            let entry = continuity.trades.entry(id).or_default();
            if let Some(generation) = generation
                && entry.generation != generation
            {
                *entry = Trades {
                    generation,
                    ..Trades::default()
                };
            }
            entry
                .watermark
                .subscribed(get_atomic_clock_realtime().get_time_ns());
        }
    }

    fn retire(&mut self, key: &Key, continuity: &mut Continuity, id: InstrumentId) {
        self.selectors.remove(key);
        self.pending.remove(key);
        match key.0 {
            Stream::Book => drop(self.books.remove(&id)),
            Stream::Mini => drop(self.tops.remove(&id)),
            Stream::Ticker => drop(self.funding.remove(&id)),
            Stream::Trade => drop(continuity.trades.remove(&id)),
        }
    }
}

impl Feed {
    fn selector(&self, stream: Stream, id: InstrumentId) -> String {
        let suffix = match stream {
            Stream::Book => self.config.book_rate_ms,
            Stream::Trade => self.config.trade_snapshot,
            Stream::Mini => 0,
            Stream::Ticker => 1000,
        };
        format!("{}@{suffix}", id.symbol)
    }

    fn spec(&self, selector: &str) -> anyhow::Result<TickSpec> {
        self.known(parse::selector_instrument(selector))?
            .with_context(|| format!("unknown GRVT selector {selector}"))
    }

    fn known(&self, symbol: &str) -> anyhow::Result<Option<TickSpec>> {
        Ok(self
            .instruments
            .read()
            .map_err(|_| anyhow::anyhow!("GRVT specs lock poisoned"))?
            .get(symbol)
            .copied())
    }

    fn release(&self, demand: &Demand, continuity: &mut Continuity) -> anyhow::Result<()> {
        for tick in continuity.released.drain(..) {
            if demand.contains_key(&(Channel::Trades, tick.instrument_id)) {
                self.sender
                    .send(DataEvent::Data(Data::Trade(tick)))
                    .map_err(|_| anyhow::anyhow!("GRVT data receiver closed"))?;
            }
        }
        for (id, generation, hole) in continuity.holes.drain(..) {
            log::warn!("GRVT {id} trade snapshot left a hole {hole:?}; filling from trade_history");
            let spec = self.known(id.symbol.as_str())?;
            let http = self.http.clone();
            let done = continuity.fills.0.clone();
            tokio::spawn(async move {
                let rows = match spec {
                    Some(spec) => {
                        http.trades(spec, Some(hole.from), Some(hole.before.1), Some(MAX_FILL))
                            .await
                    }
                    None => Err(anyhow::anyhow!("GRVT {id} was delisted")),
                };
                drop(done.send(Fill {
                    id,
                    generation,
                    hole,
                    rows,
                }));
            });
        }
        Ok(())
    }

    fn apply(&self, update: Refresh) -> anyhow::Result<Vec<InstrumentId>> {
        {
            let mut specs = self
                .instruments
                .write()
                .map_err(|_| anyhow::anyhow!("GRVT specs lock poisoned"))?;
            for row in &update.changed {
                specs.insert(row.spec.id.symbol.to_string(), row.spec);
            }
            for id in &update.removed {
                specs.remove(id.symbol.as_str());
            }
        }
        let mut ids = Vec::new();
        for row in update.changed {
            ids.push(row.spec.id);
            self.sender
                .send(DataEvent::Data(row.instrument.into()))
                .map_err(|_| anyhow::anyhow!("GRVT data receiver closed"))?;
        }
        Ok(ids)
    }

    fn wanted(&self, demand: &Demand) -> anyhow::Result<Wire> {
        let specs = self
            .instruments
            .read()
            .map_err(|_| anyhow::anyhow!("GRVT specs lock poisoned"))?;
        Ok(wire(demand, |id| specs.contains_key(id.symbol.as_str())))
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
        mut rx: watch::Receiver<Demand>,
        mut refresh: mpsc::UnboundedReceiver<Refresh>,
    ) -> anyhow::Result<impl Future<Output = ()> + Send> {
        let first = self.open().await?;
        Ok(async move {
            let mut socket = Some(first);
            let mut backoff = 1u64;
            let mut continuity = Continuity::default();
            loop {
                let started = Instant::now();
                let run = async {
                    let connection = match socket.take() {
                        Some(s) => s,
                        None => self.open().await?,
                    };
                    self.serve(connection, &mut rx, &mut refresh, &mut continuity)
                        .await
                };
                tokio::select! {
                    () = self.cancel.cancelled() => break,
                    result = run => match result {
                        Ok(()) => break,
                        Err(error) => log::warn!("GRVT public feed interrupted: {error:#}"),
                    }
                }
                if started.elapsed() >= Duration::from_secs(30) {
                    backoff = 1;
                }
                tokio::select! {
                    () = self.cancel.cancelled() => break,
                    () = sleep(Duration::from_secs(backoff)) => {}
                }
                backoff = backoff.saturating_mul(2).min(30);
            }
        })
    }

    async fn send(&self, ws: &mut Socket, frame: serde_json::Value) -> anyhow::Result<()> {
        timeout(
            Duration::from_secs(self.config.io_timeout_secs),
            ws.send(Message::text(frame.to_string())),
        )
        .await??;
        Ok(())
    }

    async fn resubscribe(
        &self,
        ws: &mut Socket,
        active: &Wire,
        wanted: &Wire,
        state: &mut Connection,
        continuity: &mut Continuity,
    ) -> anyhow::Result<()> {
        for (method, changes) in [
            ("unsubscribe", active.difference(wanted)),
            ("subscribe", wanted.difference(active)),
        ] {
            let mut by_stream = BTreeMap::<Stream, Vec<(InstrumentId, u64)>>::new();
            for &(stream, id, generation) in changes {
                by_stream.entry(stream).or_default().push((id, generation));
            }
            for (stream, ids) in by_stream {
                let request = state.next_request();
                let selectors: Vec<String> = ids
                    .iter()
                    .map(|&(id, _)| self.selector(stream, id))
                    .collect();
                for (selector, &(id, generation)) in selectors.iter().zip(&ids) {
                    let key = (stream, selector.clone());
                    if method == "subscribe" {
                        state.requested(&key, request, continuity, (id, Some(generation)));
                    } else {
                        state.retire(&key, continuity, id);
                    }
                }
                let params = if method == "subscribe" {
                    json!({"stream": stream.wire(), "selectors": selectors,
                        "use_global_sequence_number": true})
                } else {
                    json!({"stream": stream.wire(), "selectors": selectors})
                };
                self.send(
                    ws,
                    json!({"jsonrpc": "2.0", "method": method, "id": request, "params": params}),
                )
                .await?;
            }
        }
        Ok(())
    }

    async fn resync(
        &self,
        ws: &mut Socket,
        resync: Resync,
        state: &mut Connection,
        continuity: &mut Continuity,
    ) -> anyhow::Result<()> {
        let Resync { key, id, reason } = resync;
        let (stream, selector) = &key;
        let recent = state.resyncs.entry(key.clone()).or_default();
        recent.retain(|at| at.elapsed() < RESYNC_WINDOW);
        recent.push(Instant::now());
        anyhow::ensure!(
            recent.len() <= MAX_RESYNCS,
            "GRVT {} {selector} resynchronized {} times within a minute: {reason}",
            stream.wire(),
            recent.len()
        );
        log::warn!("GRVT {} {selector}: {reason}; resubscribing", stream.wire());
        let request = state.next_request();
        state.requested(&key, request, continuity, (id, None));
        self.send(
            ws,
            json!({"jsonrpc": "2.0", "method": "subscribe", "id": request,
                "params": {"stream": stream.wire(), "selectors": [selector],
                    "use_global_sequence_number": true}}),
        )
        .await
    }

    async fn serve(
        &self,
        mut ws: Socket,
        rx: &mut watch::Receiver<Demand>,
        refresh: &mut mpsc::UnboundedReceiver<Refresh>,
        continuity: &mut Continuity,
    ) -> anyhow::Result<()> {
        let io_timeout = Duration::from_secs(self.config.io_timeout_secs);
        let trade_idle = io_timeout.saturating_mul(TRADE_SNAPSHOT_IDLE_FACTOR);
        let pong_timeout = Duration::from_secs(self.config.pong_timeout_secs);
        let mut ping = interval(Duration::from_secs(self.config.heartbeat_secs));
        ping.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut health = interval(Duration::from_secs(1));
        let deadline = sleep(pong_timeout);
        tokio::pin!(deadline);
        let mut awaiting_pong = false;
        let mut ping_id = 0_u64;
        let mut state = Connection::default();
        let mut active = Wire::new();
        while let Ok(update) = refresh.try_recv() {
            self.apply(update)?;
        }
        loop {
            let demand = rx.borrow_and_update().clone();
            let wanted = self.wanted(&demand)?;
            self.resubscribe(&mut ws, &active, &wanted, &mut state, continuity)
                .await?;
            active = wanted;
            loop {
                let mut resyncs = Vec::new();
                tokio::select! {
                    change = rx.changed() => {
                        if change.is_err() {
                            return Ok(());
                        }
                        break;
                    }
                    Some(fill) = continuity.fills.1.recv() => continuity.filled(fill),
                    Some(update) = refresh.recv() => {
                        let ids = self.apply(update)?;
                        let wanted = self.wanted(&demand)?;
                        if wanted != active {
                            self.resubscribe(&mut ws, &active, &wanted, &mut state, continuity)
                                .await?;
                            active = wanted;
                        }
                        for (stream, selector) in state.selectors.keys() {
                            let symbol = parse::selector_instrument(selector);
                            if let Some(&id) = ids.iter().find(|id| id.symbol.as_str() == symbol) {
                                resyncs.push(Resync {
                                    key: (*stream, selector.clone()),
                                    id,
                                    reason: "instrument definition changed".to_owned(),
                                });
                            }
                        }
                    }
                    _ = health.tick() => {
                        let late = |(stream, _): &Key, since: &Instant| {
                            let limit = if *stream == Stream::Trade { trade_idle } else { io_timeout };
                            since.elapsed() >= limit
                        };
                        if let Some(((stream, selector), _)) = state.pending.iter().find(|(key, since)| late(key, since)) {
                            anyhow::bail!("GRVT {} acknowledgement or snapshot timeout for {selector}", stream.wire());
                        }
                    }
                    () = &mut deadline, if awaiting_pong => anyhow::bail!("GRVT heartbeat timeout"),
                    _ = ping.tick(), if !awaiting_pong => {
                        ping_id = ping_id.wrapping_add(1);
                        timeout(io_timeout, ws.send(Message::Ping(ping_id.to_be_bytes().to_vec().into()))).await??;
                        deadline.as_mut().reset(Instant::now().checked_add(pong_timeout).context("invalid Pong deadline")?);
                        awaiting_pong = true;
                    }
                    incoming = ws.next() => {
                        let message = incoming.context("GRVT stream closed")??;
                        match message {
                            Message::Text(text) => {
                                let (data, resync) = self.frame(&text, &demand, &mut state, continuity)?;
                                for data in data {
                                    self.sender
                                        .send(DataEvent::Data(data))
                                        .map_err(|_| anyhow::anyhow!("GRVT data receiver closed"))?;
                                }
                                resyncs.extend(resync);
                            }
                            Message::Pong(payload) if payload.as_ref() == ping_id.to_be_bytes() => awaiting_pong = false,
                            Message::Close(frame) => anyhow::bail!("GRVT closed connection: {frame:?}"),
                            Message::Ping(_) => timeout(io_timeout, ws.flush()).await??,
                            _ => {}
                        }
                    }
                }
                self.release(&demand, continuity)?;
                let mut sent = BTreeSet::new();
                for resync in resyncs {
                    if sent.insert(resync.key.clone()) {
                        self.resync(&mut ws, resync, &mut state, continuity).await?;
                    }
                }
            }
        }
    }

    fn reply(
        &self,
        request: Option<u64>,
        result: &SubscribeResult<'_>,
        state: &mut Connection,
        continuity: &mut Continuity,
    ) -> anyhow::Result<Vec<Resync>> {
        let stream = Stream::from_wire(result.stream).context("unknown GRVT stream")?;
        let Some(request) = request else {
            return Ok(Vec::new());
        };
        let mut resyncs = Vec::new();
        for (sub, latest, snapshots) in result.anchors()? {
            let key = (stream, sub.to_owned());
            let armed = state
                .selectors
                .get_mut(&key)
                .is_some_and(|selector| selector.acknowledged(request, latest, snapshots));
            if !armed {
                continue;
            }
            if snapshots == 0 {
                state.pending.remove(&key);
                let id = self.spec(sub)?.id;
                if stream == Stream::Trade {
                    continuity.complete_trades(id);
                } else {
                    resyncs.push(Resync {
                        key,
                        id,
                        reason: "reply declared no snapshot".to_owned(),
                    });
                }
            } else if let Some(since) = state.pending.get_mut(&key) {
                *since = Instant::now();
            }
        }
        Ok(resyncs)
    }

    fn frame(
        &self,
        text: &str,
        demand: &Demand,
        state: &mut Connection,
        continuity: &mut Continuity,
    ) -> anyhow::Result<(Vec<Data>, Vec<Resync>)> {
        let received = get_atomic_clock_realtime().get_time_ns();
        if self.config.debug_frames {
            log::debug!("GRVT raw: {text}");
        }
        let (stream, selector, sequence, prev, feed) = match parse::frame(text)? {
            Frame::Subscribed { request, result } => {
                return Ok((Vec::new(), self.reply(request, &result, state, continuity)?));
            }
            Frame::Other => return Ok((Vec::new(), Vec::new())),
            Frame::Feed {
                stream,
                selector,
                sequence,
                prev,
                feed,
            } => (stream, selector, sequence, prev, feed),
        };
        let key = (stream, selector.to_owned());
        let Some(entry) = state.selectors.get_mut(&key) else {
            return Ok((Vec::new(), Vec::new()));
        };
        let step = entry.step(sequence, prev);
        let anchor = entry.anchor();
        let spec = self.spec(selector)?;
        let resync = |reason: String| {
            Ok((
                Vec::new(),
                vec![Resync {
                    key: key.clone(),
                    id: spec.id,
                    reason,
                }],
            ))
        };
        let snapshot = match step {
            Step::Skip => {
                log::debug!("GRVT skipped {} {selector} {sequence}", stream.wire());
                return Ok((Vec::new(), Vec::new()));
            }
            Step::Gap => {
                return resync(format!(
                    "sequence {sequence} with prev {prev} broke the chain"
                ));
            }
            Step::Snapshot { complete } => {
                if complete {
                    state.pending.remove(&key);
                } else if let Some(since) = state.pending.get_mut(&key) {
                    *since = Instant::now();
                }
                Some(complete)
            }
            Step::Deliver => None,
        };
        let update = Update {
            stream,
            feed,
            snapshot,
            sequence: if snapshot.is_some() {
                anchor.context("GRVT snapshot before its reply")?
            } else {
                sequence
            },
            spec,
            received,
        };
        let wants = |channel: Channel| demand.contains_key(&(channel, spec.id));
        match Self::payload(&update, wants, state, continuity) {
            Ok(data) => Ok((data, Vec::new())),
            Err(error) if stream == Stream::Trade && snapshot.is_some() => {
                log::warn!(
                    "GRVT {} {} snapshot message quarantined: {error:#}; raw={text}",
                    stream.wire(),
                    spec.id
                );
                Ok((Vec::new(), Vec::new()))
            }
            Err(error) => resync(format!(
                "{} frame rejected: {error:#}; raw={text}",
                stream.wire()
            )),
        }
    }

    fn payload(
        update: &Update<'_>,
        wants: impl Fn(Channel) -> bool,
        state: &mut Connection,
        continuity: &mut Continuity,
    ) -> anyhow::Result<Vec<Data>> {
        let Update {
            stream,
            feed,
            snapshot,
            sequence,
            spec,
            received,
        } = *update;
        match stream {
            Stream::Trade => {
                let tick = serde_json::from_str::<WireTrade>(feed)
                    .map_err(anyhow::Error::from)
                    .and_then(|trade| Ok((trade.key()?, trade.tick(spec, received)?)));
                let trades = continuity.trades.entry(spec.id).or_default();
                let outcome = tick.map(|(key, tick)| match snapshot {
                    Some(_) => {
                        if trades.watermark.offer(key, tick.ts_event) {
                            trades.held.push(tick);
                        }
                    }
                    None if trades.watermark.live(key, tick.ts_event) => {
                        if trades.filling {
                            trades.held.push(tick);
                        } else {
                            continuity.released.push(tick);
                        }
                    }
                    None => {}
                });
                if snapshot == Some(true) {
                    continuity.complete_trades(spec.id);
                }
                outcome.map(|()| Vec::new())
            }
            Stream::Mini => state.tops.entry(spec.id).or_default().apply(
                feed,
                snapshot.is_some(),
                spec,
                wants,
                received,
            ),
            Stream::Ticker => Ok(state
                .funding
                .entry(spec.id)
                .or_default()
                .apply(feed, snapshot.is_some(), spec, received)?
                .filter(|_| wants(Channel::Funding))
                .map(Data::FundingRate)
                .into_iter()
                .collect()),
            Stream::Book => {
                let wire: WireBook = serde_json::from_str(feed)?;
                if snapshot.is_some()
                    && let Some(&published) = continuity.books.get(&spec.id)
                {
                    anyhow::ensure!(
                        sequence >= published,
                        "snapshot at {sequence} is behind published sequence {published}"
                    );
                }
                let deltas = if snapshot.is_some() {
                    state
                        .books
                        .insert(spec.id, OrderBook::new(spec.id, BookType::L2_MBP));
                    Some(wire.snapshot(spec, sequence, received)?)
                } else {
                    wire.update(spec, sequence, received)?
                };
                let Some(deltas) = deltas else {
                    return Ok(Vec::new());
                };
                let book = state
                    .books
                    .get_mut(&spec.id)
                    .context("GRVT book delta without a local book")?;
                book.apply_deltas(&deltas)?;
                if let (Some(bid), Some(ask)) = (book.best_bid_price(), book.best_ask_price()) {
                    anyhow::ensure!(
                        bid < ask,
                        "batch would cross the book: bid {bid} >= ask {ask}"
                    );
                }
                continuity.books.insert(spec.id, deltas.sequence);
                Ok(if wants(Channel::Depth) {
                    vec![Data::BookDeltas(Box::new(deltas))]
                } else {
                    Vec::new()
                })
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nautilus_model::{enums::BookAction, instruments::Instrument};
    use serde_json::Value;
    use tokio::{net::TcpListener, task::JoinHandle};
    use tokio_tungstenite::accept_async;

    const BTC: &str = "BTC_USDT_Perp";
    const ETH: &str = "ETH_USDT_Perp";

    fn spec(symbol: &str) -> anyhow::Result<TickSpec> {
        Ok(TickSpec {
            id: crate::instrument_id(symbol)?,
            tick: "0.1".parse().map_err(anyhow::Error::msg)?,
            size: "0.000000001".parse().map_err(anyhow::Error::msg)?,
            min_size: "0.001".parse().map_err(anyhow::Error::msg)?,
            funding_minutes: Some(480),
        })
    }

    fn listing(symbol: &str) -> anyhow::Result<Listing> {
        let row: Value = serde_json::from_str(
            include_str!("../test_data/all-instruments.jsonl")
                .lines()
                .next()
                .context("fixture")?,
        )?;
        let raw = row.get("raw").and_then(Value::as_str).context("raw")?;
        let received = row
            .get("ts_recv_ns")
            .and_then(Value::as_u64)
            .context("ts")?;
        parse::instruments(raw.as_bytes(), UnixNanos::from(received))?
            .into_iter()
            .find(|listing| listing.spec.id.symbol.as_str() == symbol)
            .context("missing fixture instrument")
    }

    fn specs() -> anyhow::Result<Specs> {
        Ok(Arc::new(RwLock::new(HashMap::from([
            (BTC.to_owned(), spec(BTC)?),
            (ETH.to_owned(), spec(ETH)?),
        ]))))
    }

    fn feed(
        url_ws: String,
        cancel: &CancellationToken,
    ) -> anyhow::Result<(Feed, mpsc::UnboundedReceiver<DataEvent>)> {
        feed_with(url_ws, "http://127.0.0.1:9", cancel)
    }

    fn feed_with(
        url_ws: String,
        url_http: &str,
        cancel: &CancellationToken,
    ) -> anyhow::Result<(Feed, mpsc::UnboundedReceiver<DataEvent>)> {
        let (tx, events) = mpsc::unbounded_channel();
        Ok((
            Feed {
                http: GrvtHttpClient::new(url_http, 2)?,
                config: GrvtDataClientConfig {
                    url_ws,
                    io_timeout_secs: 2,
                    heartbeat_secs: 1,
                    pong_timeout_secs: 1,
                    ..Default::default()
                },
                instruments: specs()?,
                sender: EventSender::from(tx),
                cancel: cancel.clone(),
            },
            events,
        ))
    }

    struct Server(WebSocketStream<TcpStream>);

    impl Server {
        async fn accept(listener: &TcpListener) -> anyhow::Result<Self> {
            let (tcp, _) = timeout(Duration::from_secs(5), listener.accept()).await??;
            Ok(Self(accept_async(tcp).await?))
        }

        async fn request(&mut self) -> anyhow::Result<Value> {
            timeout(Duration::from_secs(5), async {
                loop {
                    let message = self.0.next().await.context("missing request")??;
                    if message.is_text() {
                        return Ok(serde_json::from_str(message.to_text()?)?);
                    }
                }
            })
            .await?
        }

        async fn idle(&mut self, period: Duration) {
            let Some(until) = Instant::now().checked_add(period) else {
                return;
            };
            while let Ok(Some(Ok(_))) = tokio::time::timeout_at(until, self.0.next()).await {}
        }

        async fn ack(
            &mut self,
            request: &Value,
            latest: u64,
            snapshots: u64,
        ) -> anyhow::Result<()> {
            let params = request.get("params").context("params")?;
            let subs = params
                .get("selectors")
                .and_then(Value::as_array)
                .context("selectors")?;
            let reply = json!({"jsonrpc":"2.0","method":"subscribe","id":request.get("id"),
                "result":{"stream":params.get("stream"),"subs":subs,"unsubs":[],
                "num_snapshots":vec![snapshots; subs.len()],
                "first_sequence_number":vec!["0"; subs.len()],
                "latest_sequence_number":vec![latest.to_string(); subs.len()]}});
            self.send(Message::text(reply.to_string())).await
        }

        async fn send(&mut self, message: Message) -> anyhow::Result<()> {
            Ok(self.0.send(message).await?)
        }

        fn drain(mut self) -> JoinHandle<()> {
            tokio::spawn(async move {
                while let Some(Ok(message)) = self.0.next().await {
                    if message.is_close() {
                        break;
                    }
                }
            })
        }
    }

    struct Client {
        events: mpsc::UnboundedReceiver<DataEvent>,
        demand: watch::Sender<Demand>,
        refresh: mpsc::UnboundedSender<Refresh>,
        cancel: CancellationToken,
        task: JoinHandle<()>,
    }

    impl Client {
        async fn start(channels: &[(Channel, &str)]) -> anyhow::Result<(TcpListener, Self)> {
            Self::start_with(channels, "http://127.0.0.1:9").await
        }

        async fn start_with(
            channels: &[(Channel, &str)],
            url_http: &str,
        ) -> anyhow::Result<(TcpListener, Self)> {
            let listener = TcpListener::bind("127.0.0.1:0").await?;
            let cancel = CancellationToken::new();
            let (feed, events) = feed_with(
                format!("ws://{}", listener.local_addr()?),
                url_http,
                &cancel,
            )?;
            let demand = channels
                .iter()
                .zip(1..)
                .map(|(&(channel, symbol), generation)| {
                    Ok(((channel, crate::instrument_id(symbol)?), generation))
                })
                .collect::<anyhow::Result<Demand>>()?;
            let (demand, rx) = watch::channel(demand);
            let (refresh, refreshed) = mpsc::unbounded_channel();
            let task = tokio::spawn(async move {
                if let Ok(run) = feed.connect_and_run(rx, refreshed).await {
                    run.await;
                }
            });
            Ok((
                listener,
                Self {
                    events,
                    demand,
                    refresh,
                    cancel,
                    task,
                },
            ))
        }

        fn renew(&self, channel: Channel, symbol: &str, generation: u64) -> anyhow::Result<()> {
            let id = crate::instrument_id(symbol)?;
            self.demand.send_modify(|demand| {
                demand.remove(&(channel, id));
                demand.insert((channel, id), generation);
            });
            Ok(())
        }

        async fn next(&mut self) -> anyhow::Result<Data> {
            match timeout(Duration::from_secs(5), self.events.recv()).await? {
                Some(DataEvent::Data(data)) => Ok(data),
                other => anyhow::bail!("unexpected event {other:?}"),
            }
        }

        async fn book(&mut self) -> anyhow::Result<(InstrumentId, BookAction, u64)> {
            let Data::BookDeltas(batch) = self.next().await? else {
                anyhow::bail!("expected a book batch")
            };
            let first = batch.deltas.first().context("empty batch")?;
            Ok((batch.instrument_id, first.action, batch.sequence))
        }

        async fn trades(&mut self, count: usize) -> anyhow::Result<Vec<String>> {
            let mut ids = Vec::new();
            for _ in 0..count {
                let Data::Trade(tick) = self.next().await? else {
                    anyhow::bail!("expected a trade")
                };
                ids.push(tick.trade_id.to_string());
            }
            Ok(ids)
        }

        async fn quiet(&mut self) -> bool {
            timeout(Duration::from_millis(300), self.events.recv())
                .await
                .is_err()
        }

        async fn stop(self) -> anyhow::Result<()> {
            self.cancel.cancel();
            Ok(self.task.await?)
        }
    }

    fn levels(side: &[(&str, &str)]) -> Vec<Value> {
        side.iter()
            .map(|(price, size)| json!({"price":price,"size":size,"num_orders":1}))
            .collect()
    }

    fn book_for(
        symbol: &str,
        sequence: u64,
        prev: u64,
        bids: &[(&str, &str)],
        asks: &[(&str, &str)],
    ) -> Message {
        Message::text(
            json!({"stream":"v1.book.d","selector":format!("{symbol}@100"),
                "sequence_number":sequence.to_string(),"prev_sequence_number":prev.to_string(),
                "feed":{"event_time":"1795983074100000477","instrument":symbol,
                "bids":levels(bids),"asks":levels(asks)}})
            .to_string(),
        )
    }

    fn book(sequence: u64, prev: u64, bids: &[(&str, &str)], asks: &[(&str, &str)]) -> Message {
        book_for(BTC, sequence, prev, bids, asks)
    }

    const T0: u64 = 1_795_980_218_389_400_501;

    fn trade_row(instrument: &str, id: &str, time: u64) -> Value {
        json!({"event_time":time.to_string(),"instrument":instrument,
            "is_taker_buyer":true,"size":"0.000552948","price":"60383.0","trade_id":id})
    }

    fn trade_at(sequence: u64, prev: u64, id: &str, time: u64) -> Message {
        Message::text(
            json!({"stream":"v1.trade","selector":format!("{BTC}@500"),
                "sequence_number":sequence.to_string(),"prev_sequence_number":prev.to_string(),
                "feed":trade_row(BTC, id, time)})
            .to_string(),
        )
    }

    fn trade_as(instrument: &str, sequence: u64, prev: u64, id: &str) -> Message {
        Message::text(
            json!({"stream":"v1.trade","selector":format!("{BTC}@500"),
                "sequence_number":sequence.to_string(),"prev_sequence_number":prev.to_string(),
                "feed":trade_row(instrument, id, T0)})
            .to_string(),
        )
    }

    fn trade(sequence: u64, prev: u64, id: &str) -> Message {
        trade_as(BTC, sequence, prev, id)
    }

    fn mini_snapshot() -> Message {
        Message::text(
            json!({"stream":"v1.mini.d","selector":format!("{BTC}@0"),"sequence_number":"0",
                "prev_sequence_number":"0","feed":{"event_time":"1795980218389400501",
                "instrument":BTC,"mark_price":"60383.531548031"}})
            .to_string(),
        )
    }

    #[tokio::test]
    async fn gap_resubscribes_one_selector_and_book_restarts_from_clear() -> anyhow::Result<()> {
        let (listener, mut client) = Client::start(&[(Channel::Depth, BTC)]).await?;
        let mut server = Server::accept(&listener).await?;
        let first = server.request().await?;
        let params = json!({"stream":"v1.book.d","selectors":["BTC_USDT_Perp@100"],
            "use_global_sequence_number":true});
        assert_eq!(first.get("params"), Some(&params));
        server.ack(&first, 10, 1).await?;
        server
            .send(book(0, 0, &[("100.0", "1.0")], &[("100.1", "2.0")]))
            .await?;
        server.send(book(11, 10, &[("100.0", "0.0")], &[])).await?;
        server.send(book(11, 10, &[("100.0", "0.0")], &[])).await?;
        server.send(book(13, 12, &[], &[("100.2", "1.5")])).await?;
        let second = server.request().await?;
        assert_eq!(second.get("params"), Some(&params));
        assert_ne!(second.get("id"), first.get("id"));
        server.send(book(14, 13, &[], &[("100.3", "1.5")])).await?;
        server.ack(&second, 20, 1).await?;
        server
            .send(book(0, 0, &[("99.9", "1.0")], &[("100.1", "2.0")]))
            .await?;
        server.send(book(21, 18, &[("100.0", "0.5")], &[])).await?;
        let mut seen = Vec::new();
        for _ in 0..4 {
            let (_, action, sequence) = client.book().await?;
            seen.push((action, sequence));
        }
        assert_eq!(
            seen,
            [
                (BookAction::Clear, 10),
                (BookAction::Delete, 11),
                (BookAction::Clear, 20),
                (BookAction::Update, 21),
            ]
        );
        assert!(
            timeout(Duration::from_millis(100), listener.accept())
                .await
                .is_err(),
            "the socket must stay up"
        );
        client.stop().await
    }

    #[tokio::test]
    async fn crossing_delta_is_withheld_and_resubscribes() -> anyhow::Result<()> {
        let (listener, mut client) = Client::start(&[(Channel::Depth, BTC)]).await?;
        let mut server = Server::accept(&listener).await?;
        let first = server.request().await?;
        server.ack(&first, 10, 1).await?;
        server
            .send(book(0, 0, &[("100.0", "1.0")], &[("101.0", "1.0")]))
            .await?;
        server.send(book(11, 10, &[("102.0", "1.0")], &[])).await?;
        let second = server.request().await?;
        server.ack(&second, 20, 1).await?;
        server
            .send(book(0, 0, &[("100.0", "1.0")], &[("101.0", "1.0")]))
            .await?;
        assert_eq!(client.book().await?.1, BookAction::Clear);
        let (_, action, sequence) = client.book().await?;
        assert_eq!(
            (action, sequence),
            (BookAction::Clear, 20),
            "crossed batch published"
        );
        client.stop().await
    }

    #[tokio::test]
    async fn retired_subscribe_reply_and_snapshot_are_ignored() -> anyhow::Result<()> {
        let (listener, mut client) = Client::start(&[(Channel::Depth, BTC)]).await?;
        let mut server = Server::accept(&listener).await?;
        let retired = server.request().await?;
        client.demand.send(Demand::new())?;
        let unsubscribe = server.request().await?;
        assert_eq!(
            unsubscribe.get("method").and_then(Value::as_str),
            Some("unsubscribe")
        );
        client
            .demand
            .send(Demand::from([((Channel::Depth, spec(BTC)?.id), 2)]))?;
        let current = server.request().await?;
        server.ack(&retired, 5, 1).await?;
        server
            .send(book(0, 0, &[("90.0", "1.0")], &[("90.1", "1.0")]))
            .await?;
        server.ack(&current, 9, 1).await?;
        server
            .send(book(0, 0, &[("100.0", "1.0")], &[("100.1", "1.0")]))
            .await?;
        assert_eq!(client.book().await?, (spec(BTC)?.id, BookAction::Clear, 9));
        assert!(client.quiet().await);
        client.stop().await
    }

    #[tokio::test]
    async fn changed_definition_resubscribes_only_that_instrument() -> anyhow::Result<()> {
        let (listener, mut client) =
            Client::start(&[(Channel::Depth, BTC), (Channel::Depth, ETH)]).await?;
        let mut server = Server::accept(&listener).await?;
        let first = server.request().await?;
        server.ack(&first, 10, 1).await?;
        server
            .send(book(0, 0, &[("100.0", "1.0")], &[("100.1", "1.0")]))
            .await?;
        server
            .send(book_for(ETH, 0, 0, &[("10.0", "1.0")], &[("10.1", "1.0")]))
            .await?;
        client.book().await?;
        client.book().await?;
        client.refresh.send(Refresh {
            changed: vec![listing(BTC)?],
            removed: Vec::new(),
        })?;
        let Data::Instrument(definition) = client.next().await? else {
            anyhow::bail!("the new definition must precede data decoded with it")
        };
        assert_eq!(definition.id(), spec(BTC)?.id);
        let second = server.request().await?;
        assert_eq!(
            second.pointer("/params/selectors"),
            Some(&json!(["BTC_USDT_Perp@100"]))
        );
        server.ack(&second, 30, 1).await?;
        server
            .send(book(0, 0, &[("100.0", "1.0")], &[("100.1", "1.0")]))
            .await?;
        server
            .send(book_for(ETH, 31, 10, &[("10.0", "2.0")], &[]))
            .await?;
        assert_eq!(client.book().await?, (spec(BTC)?.id, BookAction::Clear, 30));
        assert_eq!(
            client.book().await?,
            (spec(ETH)?.id, BookAction::Update, 31)
        );
        client.stop().await
    }

    #[tokio::test]
    async fn repeated_gaps_on_one_selector_reconnect() -> anyhow::Result<()> {
        let (listener, client) = Client::start(&[(Channel::Depth, BTC)]).await?;
        let mut server = Server::accept(&listener).await?;
        for _ in 0..=MAX_RESYNCS {
            let request = server.request().await?;
            server.ack(&request, 10, 1).await?;
            server
                .send(book(0, 0, &[("100.0", "1.0")], &[("100.1", "2.0")]))
                .await?;
            server.send(book(13, 12, &[], &[])).await?;
        }
        let _closing = server.drain();
        Server::accept(&listener).await?;
        client.stop().await
    }

    #[tokio::test]
    async fn reconnect_and_resubscribe_snapshots_recover_missed_trades_once() -> anyhow::Result<()>
    {
        let (listener, mut client) = Client::start(&[(Channel::Trades, BTC)]).await?;
        let mut server = Server::accept(&listener).await?;
        let request = server.request().await?;
        server.ack(&request, 2, 2).await?;
        server.send(trade(0, 0, "1-1")).await?;
        server.send(trade(0, 0, "2-1")).await?;
        server.send(trade(3, 2, "3-1")).await?;
        server.0.close(None).await?;
        let mut server = Server::accept(&listener).await?;
        let request = server.request().await?;
        server.ack(&request, 8, 4).await?;
        for id in ["2-1", "3-1", "4-1", "4-2"] {
            server.send(trade(0, 0, id)).await?;
        }
        server.send(trade(9, 8, "4-2")).await?;
        server.send(trade(10, 9, "5-1")).await?;
        server.send(trade(12, 11, "6-2")).await?;
        let request = server.request().await?;
        server.ack(&request, 12, 3).await?;
        for id in ["5-1", "6-1", "6-2"] {
            server.send(trade(0, 0, id)).await?;
        }
        assert_eq!(
            client.trades(6).await?,
            ["3-1", "4-1", "4-2", "5-1", "6-1", "6-2"]
        );
        assert!(client.quiet().await);
        client.stop().await
    }

    #[tokio::test]
    async fn recovery_hole_is_filled_from_trade_history_in_order() -> anyhow::Result<()> {
        let (base, seen) = crate::http::tests::mock(|_, _| {
            let rows: Vec<Value> = [("10-1", 0), ("11-1", 1), ("12-1", 2), ("20-1", 10)]
                .iter()
                .map(|&(id, offset)| trade_row(BTC, id, T0 + offset))
                .collect();
            json!({"result": rows, "next": ""})
        })
        .await?;
        let (listener, mut client) = Client::start_with(&[(Channel::Trades, BTC)], &base).await?;
        let mut server = Server::accept(&listener).await?;
        let request = server.request().await?;
        server.ack(&request, 2, 1).await?;
        server.send(trade_at(0, 0, "10-1", T0)).await?;
        server.0.close(None).await?;
        let mut server = Server::accept(&listener).await?;
        let request = server.request().await?;
        server.ack(&request, 30, 2).await?;
        server.send(trade_at(0, 0, "20-1", T0 + 10)).await?;
        server.send(trade_at(0, 0, "21-1", T0 + 11)).await?;
        server.send(trade_at(31, 30, "22-1", T0 + 12)).await?;
        assert_eq!(
            client.trades(5).await?,
            ["11-1", "12-1", "20-1", "21-1", "22-1"]
        );
        assert!(client.quiet().await);
        let (path, body) = seen
            .lock()
            .map_err(|_| anyhow::anyhow!("lock"))?
            .first()
            .cloned()
            .context("no trade_history request")?;
        assert!(path.ends_with("trade_history"), "{path}");
        assert_eq!(
            (body.get("start_time"), body.get("end_time")),
            (
                Some(&json!(T0.to_string())),
                Some(&json!((T0 + 10).to_string()))
            )
        );
        client.stop().await
    }

    #[tokio::test]
    async fn interrupted_first_snapshot_never_publishes_history() -> anyhow::Result<()> {
        let (listener, mut client) = Client::start(&[(Channel::Trades, BTC)]).await?;
        let mut server = Server::accept(&listener).await?;
        let request = server.request().await?;
        server.ack(&request, 5, 4).await?;
        server.send(trade(0, 0, "1-1")).await?;
        server.send(trade(0, 0, "2-1")).await?;
        server.0.close(None).await?;
        let mut server = Server::accept(&listener).await?;
        let request = server.request().await?;
        server.ack(&request, 9, 4).await?;
        for id in ["2-1", "3-1", "4-1", "5-1"] {
            server.send(trade(0, 0, id)).await?;
        }
        server.send(trade(10, 9, "6-1")).await?;
        assert_eq!(client.trades(1).await?, ["6-1"]);
        assert!(client.quiet().await);
        client.stop().await
    }

    #[tokio::test]
    async fn zero_declared_snapshots_accept_the_first_live_trade() -> anyhow::Result<()> {
        let (listener, mut client) = Client::start(&[(Channel::Trades, BTC)]).await?;
        let mut server = Server::accept(&listener).await?;
        let request = server.request().await?;
        server.ack(&request, 7, 0).await?;
        server.send(trade(8, 7, "1-1")).await?;
        server.send(trade(9, 8, "2-1")).await?;
        assert_eq!(client.trades(2).await?, ["1-1", "2-1"]);
        assert!(
            timeout(Duration::from_millis(300), server.request())
                .await
                .is_err(),
            "no resubscribe expected"
        );
        client.stop().await
    }

    #[tokio::test]
    async fn rejected_live_trade_resubscribes_without_moving_the_watermark() -> anyhow::Result<()> {
        let (listener, mut client) = Client::start(&[(Channel::Trades, BTC)]).await?;
        let mut server = Server::accept(&listener).await?;
        let request = server.request().await?;
        server.ack(&request, 1, 1).await?;
        server.send(trade(0, 0, "1-1")).await?;
        server.send(trade_as(ETH, 2, 1, "9-1")).await?;
        let resubscribe = server.request().await?;
        server.send(trade(3, 2, "2-1")).await?;
        server.ack(&resubscribe, 3, 2).await?;
        server.send(trade(0, 0, "1-1")).await?;
        server.send(trade(0, 0, "2-1")).await?;
        server.send(trade(4, 3, "3-1")).await?;
        assert_eq!(client.trades(2).await?, ["2-1", "3-1"]);
        assert!(client.quiet().await);
        client.stop().await
    }

    #[tokio::test]
    async fn reacquired_book_restarts_from_a_snapshot_even_when_coalesced() -> anyhow::Result<()> {
        let (listener, mut client) = Client::start(&[(Channel::Depth, BTC)]).await?;
        let mut server = Server::accept(&listener).await?;
        let first = server.request().await?;
        server.ack(&first, 10, 1).await?;
        server
            .send(book(0, 0, &[("100.0", "1.0")], &[("100.1", "1.0")]))
            .await?;
        assert_eq!(client.book().await?.1, BookAction::Clear);
        client.renew(Channel::Depth, BTC, 2)?;
        let unsubscribe = server.request().await?;
        assert_eq!(
            unsubscribe.get("method").and_then(Value::as_str),
            Some("unsubscribe")
        );
        let subscribe = server.request().await?;
        server.send(book(11, 10, &[("100.0", "2.0")], &[])).await?;
        server.ack(&subscribe, 12, 1).await?;
        server
            .send(book(0, 0, &[("100.0", "2.0")], &[("100.1", "1.0")]))
            .await?;
        assert_eq!(client.book().await?, (spec(BTC)?.id, BookAction::Clear, 12));
        client.stop().await
    }

    #[tokio::test]
    async fn trades_requested_again_during_backoff_start_a_new_watermark() -> anyhow::Result<()> {
        let (listener, mut client) = Client::start(&[(Channel::Trades, BTC)]).await?;
        let mut server = Server::accept(&listener).await?;
        let request = server.request().await?;
        server.ack(&request, 2, 2).await?;
        server.send(trade(0, 0, "1-1")).await?;
        server.send(trade(0, 0, "2-1")).await?;
        server.send(trade(3, 2, "3-1")).await?;
        assert_eq!(client.trades(1).await?, ["3-1"]);
        server.0.close(None).await?;
        client.renew(Channel::Trades, BTC, 2)?;
        let mut server = Server::accept(&listener).await?;
        let request = server.request().await?;
        server.ack(&request, 8, 3).await?;
        for id in ["3-1", "4-1", "4-2"] {
            server.send(trade(0, 0, id)).await?;
        }
        server.send(trade(9, 8, "5-1")).await?;
        assert_eq!(
            client.trades(1).await?,
            ["5-1"],
            "trades from the unsubscribed interval leaked"
        );
        client.stop().await
    }

    #[tokio::test]
    async fn reconnect_snapshot_behind_the_published_book_is_retried() -> anyhow::Result<()> {
        let (listener, mut client) = Client::start(&[(Channel::Depth, BTC)]).await?;
        let mut server = Server::accept(&listener).await?;
        let request = server.request().await?;
        server.ack(&request, 20, 1).await?;
        server
            .send(book(0, 0, &[("100.0", "1.0")], &[("100.1", "1.0")]))
            .await?;
        server.send(book(21, 20, &[("100.0", "2.0")], &[])).await?;
        assert_eq!(client.book().await?.2, 20);
        assert_eq!(client.book().await?.2, 21);
        server.0.close(None).await?;
        let mut server = Server::accept(&listener).await?;
        let request = server.request().await?;
        server.ack(&request, 15, 1).await?;
        server
            .send(book(0, 0, &[("99.0", "1.0")], &[("100.1", "1.0")]))
            .await?;
        let retry = server.request().await?;
        server.ack(&retry, 25, 1).await?;
        server
            .send(book(0, 0, &[("100.0", "1.0")], &[("100.1", "1.0")]))
            .await?;
        assert_eq!(client.book().await?, (spec(BTC)?.id, BookAction::Clear, 25));
        client.stop().await
    }

    #[tokio::test]
    async fn batched_reply_without_snapshots_resubscribes_every_selector() -> anyhow::Result<()> {
        let (listener, client) =
            Client::start(&[(Channel::Depth, BTC), (Channel::Depth, ETH)]).await?;
        let mut server = Server::accept(&listener).await?;
        let request = server.request().await?;
        server.ack(&request, 10, 0).await?;
        let mut selectors = Vec::new();
        for _ in 0..2 {
            let retry = server.request().await?;
            selectors.push(retry.pointer("/params/selectors/0").cloned());
        }
        selectors.sort_by_key(|selector| selector.as_ref().map(ToString::to_string));
        assert_eq!(
            selectors,
            [
                Some(json!("BTC_USDT_Perp@100")),
                Some(json!("ETH_USDT_Perp@100"))
            ]
        );
        client.stop().await
    }

    #[tokio::test]
    async fn delisted_market_is_unsubscribed_and_others_keep_streaming() -> anyhow::Result<()> {
        let (listener, mut client) =
            Client::start(&[(Channel::Depth, BTC), (Channel::Depth, ETH)]).await?;
        let mut server = Server::accept(&listener).await?;
        let first = server.request().await?;
        server.ack(&first, 10, 1).await?;
        server
            .send(book_for(ETH, 0, 0, &[("10.0", "1.0")], &[("10.1", "1.0")]))
            .await?;
        client.book().await?;
        client.refresh.send(Refresh {
            changed: Vec::new(),
            removed: vec![spec(BTC)?.id],
        })?;
        let unsubscribe = server.request().await?;
        assert_eq!(
            (
                unsubscribe.get("method"),
                unsubscribe.pointer("/params/selectors")
            ),
            (
                Some(&json!("unsubscribe")),
                Some(&json!(["BTC_USDT_Perp@100"]))
            )
        );
        server
            .send(book_for(ETH, 11, 10, &[("10.0", "2.0")], &[]))
            .await?;
        assert_eq!(
            client.book().await?,
            (spec(ETH)?.id, BookAction::Update, 11)
        );
        client.stop().await
    }

    async fn served(case: &'static str, channel: Channel) -> anyhow::Result<Option<anyhow::Error>> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let cancel = CancellationToken::new();
        let (feed, _events) = feed(format!("ws://{}", listener.local_addr()?), &cancel)?;
        let server = tokio::spawn(async move {
            let mut server = Server::accept(&listener).await?;
            let request = server.request().await?;
            match case {
                "no reply" => {}
                "no mini snapshot" => server.ack(&request, 1, 1).await?,
                "stalled trade snapshot" => {
                    server.ack(&request, 1, 500).await?;
                    server.send(trade(0, 0, "1-1")).await?;
                }
                "slow trade snapshot" => {
                    server.ack(&request, 1, 500).await?;
                    for n in 1..=8 {
                        server.send(trade(0, 0, &format!("{n}-1"))).await?;
                        server.idle(Duration::from_secs(1)).await;
                    }
                }
                _ => {
                    server.ack(&request, 1, 1).await?;
                    server.send(mini_snapshot()).await?;
                    sleep(Duration::from_secs(10)).await;
                }
            }
            server.drain().await?;
            anyhow::Ok(())
        });
        let (_demand, mut rx) = watch::channel(Demand::from([((channel, spec(BTC)?.id), 1)]));
        let (_refresh, mut refreshed) = mpsc::unbounded_channel();
        let socket = feed.open().await?;
        let limit = if channel == Channel::Trades { 9 } else { 4 };
        let result = timeout(
            Duration::from_secs(limit),
            feed.serve(socket, &mut rx, &mut refreshed, &mut Continuity::default()),
        )
        .await;
        server.abort();
        Ok(result.ok().and_then(Result::err))
    }

    #[tokio::test]
    async fn missing_pong_reply_or_snapshot_fail_the_socket() -> anyhow::Result<()> {
        for (case, expected) in [
            ("no pong", "heartbeat"),
            ("no reply", "acknowledgement"),
            ("no mini snapshot", "snapshot"),
        ] {
            let error = served(case, Channel::Quotes)
                .await?
                .with_context(|| format!("{case}: unhealthy socket stayed up"))?;
            assert!(error.to_string().contains(expected), "{case}: {error}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn slow_trade_snapshot_keeps_the_socket_while_it_progresses() -> anyhow::Result<()> {
        let error = served("slow trade snapshot", Channel::Trades).await?;
        assert!(error.is_none(), "{error:?}");
        Ok(())
    }

    #[tokio::test]
    async fn stalled_trade_snapshot_fails_the_socket() -> anyhow::Result<()> {
        let error = served("stalled trade snapshot", Channel::Trades)
            .await?
            .context("a stalled trade snapshot kept the socket")?;
        assert!(error.to_string().contains("snapshot"), "{error}");
        Ok(())
    }
}
