//! Public `TxFlow` node stream on `/ws`. The node never acknowledges a subscription, so health
//! comes from JSON ping/PONG and from each book's own frames. Any frame that arrives while a PONG
//! is awaited extends its deadline: when the node falls behind, its PONG queues behind the
//! backlog, and a connection still delivering late frames is kept rather than dropped with its
//! buffered data. Book frames three seconds behind venue time log a warning until they catch up.
//! `l2BookDepth` sequences increase per
//! instrument within one connection only; a delta whose `prevSeq` is not the last published `seq`
//! marks the book unsynced, drops further deltas, and resubscribes, which makes the node send a
//! fresh snapshot at once. A book silent for `stale_book_secs` is resubscribed the same way.
//! Because the venue restarts sequences on a new connection, a snapshot that would not move past
//! the last published sequence shifts that book's sequences past it, so published sequences keep
//! rising across reconnects; gap checks still use the venue's own numbers.
//! Each book goes through a `Ladder` that keeps the venue's 200-level window, and the same
//! subscription feeds book deltas and top-ten depth. Demand arrives as one map from each
//! subscription to the generation it was added in, so a join is never read apart from the demand
//! it belongs to. A deltas consumer joining a live book resubscribes it and gets no delta before
//! the next snapshot; a depth consumer gets the next top ten. A trade subscription with a new
//! generation starts afresh and drops any fills or REST reads held for the previous one. Mark,
//! index and funding share one `allAssetCtxs` subscription (every market, about every three
//! seconds). Trades are de-duplicated by venue `tid` (last 65,536) across reconnects, and trades
//! sent during an outage are read back from REST (see `recovery`). A payload that does not fit
//! its instrument is dropped with a warning naming the channel, market and error; its raw frame
//! is logged only with `debug_frames`. Transport failures, heartbeat loss and venue errors
//! reconnect.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use anyhow::Context;
use futures_util::{SinkExt, StreamExt};
use nautilus_common::{live::sender::EventSender, messages::DataEvent};
use nautilus_core::{UnixNanos, time::get_atomic_clock_realtime};
use nautilus_model::{data::Data, identifiers::InstrumentId};
use serde::Deserialize;
use serde_json::{json, value::RawValue};
use tokio::{
    net::TcpStream,
    sync::watch,
    task::JoinSet,
    time::{Instant, interval, sleep, timeout},
};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, connect_async,
    tungstenite::{Message, client::IntoClientRequest, http::HeaderValue},
};
use tokio_util::sync::CancellationToken;

use crate::{
    book::Ladder,
    common::Stamps,
    config::TxflowDataClientConfig,
    http::TxflowHttpClient,
    parse::{TickSpec, WireBbo, WireCtx, WireDepth, WireTrade},
    recovery::{Held, Mark, RECOVERY_ATTEMPTS, TradeKey, backfill},
};

const RECENT_TRADES: usize = 65_536;
const LAG_WARN_MS: u64 = 3_000;
const LAG_CLEAR_MS: u64 = 1_000;

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(crate) enum Channel {
    Trades,
    Quotes,
    Depth,
    Depth10,
    Mark,
    Index,
    Funding,
}

pub(crate) type Demand = BTreeMap<(Channel, InstrumentId), u64>;
type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
enum Wire {
    Trades(u64),
    Bbo(u64),
    Depth(u64),
    AllCtxs,
}

impl Wire {
    fn frame(self, method: &str) -> String {
        let (kind, coin) = match self {
            Self::Trades(index) => ("trades", Some(index)),
            Self::Bbo(index) => ("bbo", Some(index)),
            Self::Depth(index) => ("l2BookDepth", Some(index)),
            Self::AllCtxs => ("allAssetCtxs", None),
        };
        let subscription = coin.map_or_else(
            || json!({"type": kind}),
            |coin| json!({"type": kind, "coin": coin.to_string()}),
        );
        json!({"method": method, "type": kind, "subscription": subscription}).to_string()
    }
}

#[derive(Debug)]
struct BookState {
    last_seq: Option<u64>,
    offset: u64,
    last_frame: Instant,
    ladder: Ladder,
}

impl BookState {
    fn new() -> Self {
        Self {
            last_seq: None,
            offset: 0,
            last_frame: Instant::now(),
            ladder: Ladder::default(),
        }
    }
}

#[derive(Debug, Default)]
struct Carried {
    book_floors: HashMap<u64, u64>,
    recent: RecentTrades,
    owners: HashMap<u64, u64>,
    marks: HashMap<u64, Mark>,
    recovering: HashMap<u64, Recovery>,
}

#[derive(Debug, Default)]
struct Recovery {
    due: Option<Instant>,
    held: Vec<Held>,
    attempts: u8,
}

type Fetched = (u64, u64, anyhow::Result<(Vec<u8>, UnixNanos)>);

#[derive(Debug, Default)]
pub(crate) struct RecentTrades {
    order: VecDeque<u64>,
    seen: HashSet<u64>,
}

impl RecentTrades {
    fn insert(&mut self, tid: u64) -> bool {
        if !self.seen.insert(tid) {
            return false;
        }
        self.order.push_back(tid);
        if self.order.len() > RECENT_TRADES
            && let Some(old) = self.order.pop_front()
        {
            self.seen.remove(&old);
        }
        true
    }
}

#[derive(Deserialize)]
struct Envelope<'a> {
    channel: Option<&'a str>,
    method: Option<&'a str>,
    #[serde(rename = "type")]
    kind: Option<&'a str>,
    #[serde(borrow)]
    data: Option<&'a RawValue>,
}

pub(crate) struct Stream {
    pub config: TxflowDataClientConfig,
    pub http: TxflowHttpClient,
    pub specs: HashMap<u64, TickSpec>,
    pub sender: EventSender<DataEvent>,
    pub cancel: CancellationToken,
    pub connected: Arc<AtomicBool>,
    pub recovery_delay: Duration,
    pub stamps: Stamps,
}

struct Session {
    books: HashMap<u64, BookState>,
    resync: BTreeSet<u64>,
    awaiting_pong: bool,
    lagging: bool,
}

impl Session {
    fn new() -> Self {
        Self {
            books: HashMap::new(),
            resync: BTreeSet::new(),
            awaiting_pong: false,
            lagging: false,
        }
    }
}

impl Stream {
    async fn open(&self) -> anyhow::Result<Socket> {
        let mut request = self.config.url_ws.as_str().into_client_request()?;
        request.headers_mut().insert(
            "user-agent",
            HeaderValue::from_static(concat!("nt-dex-txflow/", env!("CARGO_PKG_VERSION"))),
        );
        Ok(timeout(
            Duration::from_secs(self.config.io_timeout_secs),
            connect_async(request),
        )
        .await??
        .0)
    }

    fn index(&self, id: InstrumentId) -> Option<u64> {
        self.specs
            .values()
            .find(|spec| spec.id == id)
            .map(|spec| spec.index)
    }

    fn wires(&self, demand: &Demand) -> BTreeSet<Wire> {
        demand
            .keys()
            .filter_map(|&(channel, id)| {
                Some(match channel {
                    Channel::Trades => Wire::Trades(self.index(id)?),
                    Channel::Quotes => Wire::Bbo(self.index(id)?),
                    Channel::Depth | Channel::Depth10 => Wire::Depth(self.index(id)?),
                    Channel::Mark | Channel::Index | Channel::Funding => Wire::AllCtxs,
                })
            })
            .collect()
    }

    pub(crate) async fn connect_and_run(
        self,
        mut rx: watch::Receiver<Demand>,
    ) -> anyhow::Result<impl Future<Output = ()> + Send> {
        let first = self.open().await?;
        self.connected.store(true, Ordering::Release);
        Ok(async move {
            let mut socket = Some(first);
            let mut backoff = 1u64;
            let mut trades = Carried::default();
            while !self.sender.is_closed() {
                let started = Instant::now();
                let run = async {
                    let connection = match socket.take() {
                        Some(s) => s,
                        None => self.open().await?,
                    };
                    self.connected.store(true, Ordering::Release);
                    self.serve(connection, &mut rx, &mut trades).await
                };
                tokio::select! {
                    () = self.cancel.cancelled() => break,
                    result = run => match result {
                        Ok(()) => break,
                        Err(error) => log::warn!("TxFlow public feed interrupted: {error:#}"),
                    }
                }
                self.connected.store(false, Ordering::Release);
                if started.elapsed() >= Duration::from_secs(30) {
                    backoff = 1;
                }
                tokio::select! {
                    () = self.cancel.cancelled() => break,
                    () = sleep(Duration::from_secs(backoff)) => {}
                }
                backoff = backoff.saturating_mul(2).min(30);
            }
            self.connected.store(false, Ordering::Release);
        })
    }

    async fn send(&self, ws: &mut Socket, text: String) -> anyhow::Result<()> {
        timeout(
            Duration::from_secs(self.config.io_timeout_secs),
            ws.send(Message::text(text)),
        )
        .await??;
        Ok(())
    }

    fn own_trades(&self, demand: &Demand, trades: &mut Carried) -> HashSet<u64> {
        let owners: HashMap<u64, u64> = demand
            .iter()
            .filter(|((channel, _), _)| *channel == Channel::Trades)
            .filter_map(|(&(_, id), &generation)| Some((self.index(id)?, generation)))
            .collect();
        let fresh: HashSet<u64> = owners
            .iter()
            .filter(|&(index, generation)| trades.owners.get(index) != Some(generation))
            .map(|(&index, _)| index)
            .collect();
        trades
            .marks
            .retain(|index, _| owners.contains_key(index) && !fresh.contains(index));
        trades
            .recovering
            .retain(|index, _| owners.contains_key(index) && !fresh.contains(index));
        let now = get_atomic_clock_realtime().get_time_ns().as_u64() / 1_000_000;
        for &index in &fresh {
            trades.marks.insert(index, Mark::since(now));
        }
        trades.owners = owners;
        fresh
    }

    async fn apply_demand(
        &self,
        ws: &mut Socket,
        subscribed: &BTreeSet<Wire>,
        wanted: &BTreeSet<Wire>,
        session: &mut Session,
        fresh: &HashSet<u64>,
        trades: &mut Carried,
    ) -> anyhow::Result<()> {
        for &wire in subscribed.difference(wanted) {
            self.send(ws, wire.frame("unsubscribe")).await?;
            if let Wire::Depth(index) = wire {
                session.books.remove(&index);
            }
        }
        for &wire in wanted.difference(subscribed) {
            self.send(ws, wire.frame("subscribe")).await?;
            match wire {
                Wire::Depth(index) => {
                    session.books.insert(index, BookState::new());
                }
                Wire::Trades(index) if !fresh.contains(&index) => {
                    let recovery = trades.recovering.entry(index).or_default();
                    recovery.due = Instant::now().checked_add(self.recovery_delay);
                }
                Wire::Trades(_) | Wire::Bbo(_) | Wire::AllCtxs => {}
            }
        }
        Ok(())
    }

    fn share_books(
        &self,
        before: &Demand,
        demand: &Demand,
        subscribed: &BTreeSet<Wire>,
        session: &mut Session,
    ) {
        for (&(channel, id), generation) in demand {
            if before.get(&(channel, id)) == Some(generation) {
                continue;
            }
            let Some(index) = self.index(id) else {
                continue;
            };
            let Some(book) = session.books.get_mut(&index) else {
                continue;
            };
            if !subscribed.contains(&Wire::Depth(index)) {
                continue;
            }
            match channel {
                Channel::Depth10 => book.ladder.forget_top(),
                Channel::Depth if book.last_seq.take().is_some() => {
                    session.resync.insert(index);
                }
                _ => {}
            }
        }
    }

    async fn serve(
        &self,
        mut ws: Socket,
        rx: &mut watch::Receiver<Demand>,
        trades: &mut Carried,
    ) -> anyhow::Result<()> {
        let stale = Duration::from_secs(self.config.stale_book_secs);
        let pong_timeout = Duration::from_secs(self.config.pong_timeout_secs);
        let mut subscribed = BTreeSet::new();
        let mut session = Session::new();
        let mut recoveries = JoinSet::<Fetched>::new();
        let mut health = interval(Duration::from_secs(1));
        let mut ping = interval(Duration::from_secs(self.config.heartbeat_secs));
        ping.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let deadline = sleep(pong_timeout);
        tokio::pin!(deadline);
        let mut before = Demand::new();
        loop {
            let demand = rx.borrow_and_update().clone();
            let wanted = self.wires(&demand);
            let fresh = self.own_trades(&demand, trades);
            self.apply_demand(&mut ws, &subscribed, &wanted, &mut session, &fresh, trades)
                .await?;
            self.share_books(&before, &demand, &subscribed, &mut session);
            subscribed = wanted;
            loop {
                for index in std::mem::take(&mut session.resync) {
                    let wire = Wire::Depth(index);
                    if subscribed.contains(&wire) {
                        self.send(&mut ws, wire.frame("unsubscribe")).await?;
                        self.send(&mut ws, wire.frame("subscribe")).await?;
                    }
                }
                tokio::select! {
                    change = rx.changed() => {
                        if change.is_err() {
                            return Ok(());
                        }
                        break;
                    }
                    Some(joined) = recoveries.join_next(), if !recoveries.is_empty() => {
                        let (index, generation, fetched) = joined.context("TxFlow trade recovery task failed")?;
                        for data in self.recovered(index, generation, fetched, trades) {
                            if self.sender.send(DataEvent::Data(self.stamps.data(data))).is_err() { return Ok(()); }
                        }
                    }
                    _ = health.tick() => {
                        if self.sender.is_closed() { return Ok(()); }
                        for (&index, recovery) in &mut trades.recovering {
                            if let Some(&generation) = trades.owners.get(&index)
                                && recovery.due.is_some_and(|due| due <= Instant::now())
                            {
                                recovery.due = None;
                                let http = self.http.clone();
                                recoveries.spawn(async move { (index, generation, http.recent_trades_raw(index).await) });
                            }
                        }
                        for (&index, book) in &mut session.books {
                            if book.last_frame.elapsed() >= stale {
                                log::warn!("TxFlow book {index} silent for {}s; resubscribing", stale.as_secs());
                                book.last_seq = None;
                                book.last_frame = Instant::now();
                                session.resync.insert(index);
                            }
                        }
                    }
                    () = &mut deadline, if session.awaiting_pong => anyhow::bail!("TxFlow heartbeat timeout"),
                    _ = ping.tick() => {
                        self.send(&mut ws, r#"{"method":"ping"}"#.to_owned()).await?;
                        if !session.awaiting_pong {
                            deadline.as_mut().reset(Instant::now().checked_add(pong_timeout).context("invalid PONG deadline")?);
                            session.awaiting_pong = true;
                        }
                    }
                    incoming = ws.next() => {
                        let message = incoming.context("TxFlow stream closed")??;
                        if session.awaiting_pong {
                            deadline.as_mut().reset(Instant::now().checked_add(pong_timeout).context("invalid PONG deadline")?);
                        }
                        match message {
                            Message::Text(text) => {
                                for data in self.frame(&text, &demand, &mut session, trades)? {
                                    if self.sender.send(DataEvent::Data(self.stamps.data(data))).is_err() { return Ok(()); }
                                }
                            }
                            Message::Close(frame) => anyhow::bail!("TxFlow closed connection: {frame:?}"),
                            _ => {}
                        }
                    }
                }
            }
            before = demand;
        }
    }

    fn spec(&self, index: u64) -> anyhow::Result<TickSpec> {
        self.specs
            .get(&index)
            .copied()
            .with_context(|| format!("unknown TxFlow instrument {index}"))
    }

    fn frame(
        &self,
        text: &str,
        demand: &Demand,
        session: &mut Session,
        trades: &mut Carried,
    ) -> anyhow::Result<Vec<Data>> {
        let received = get_atomic_clock_realtime().get_time_ns();
        if self.config.debug_frames {
            log::debug!("TxFlow raw: {text}");
        }
        let frame: Envelope = serde_json::from_str(text)?;
        if frame.method == Some("PONG") {
            session.awaiting_pong = false;
            return Ok(Vec::new());
        }
        if frame.kind == Some("error") || frame.channel == Some("error") {
            anyhow::bail!("TxFlow error frame: {text}");
        }
        let (Some(channel), Some(data)) = (frame.channel, frame.data) else {
            return Ok(Vec::new());
        };
        let result = match channel {
            "l2BookDepth" => self.depth(data.get(), demand, session, trades, received),
            "bbo" => self.bbo(data.get(), demand, received),
            "trades" => self.trades(data.get(), demand, trades, received),
            "allAssetCtxs" => self.contexts(data.get(), demand, received),
            _ => Ok(Vec::new()),
        };
        result.or_else(|error| {
            log::warn!("{}", quarantined(channel, data.get(), &error));
            if self.config.debug_frames {
                log::debug!("TxFlow quarantined raw: {text}");
            }
            Ok(Vec::new())
        })
    }

    fn depth(
        &self,
        data: &str,
        demand: &Demand,
        session: &mut Session,
        carried: &mut Carried,
        received: UnixNanos,
    ) -> anyhow::Result<Vec<Data>> {
        let depth: WireDepth = serde_json::from_str(data)?;
        let spec = self.spec(depth.id)?;
        let lag_ms = (received.as_u64() / 1_000_000).saturating_sub(depth.time);
        if !session.lagging && lag_ms >= LAG_WARN_MS {
            session.lagging = true;
            log::warn!("TxFlow node frames are arriving {lag_ms} ms behind venue time");
        } else if session.lagging && lag_ms < LAG_CLEAR_MS {
            session.lagging = false;
            log::info!("TxFlow node frames caught up with venue time");
        }
        let Some(book) = session.books.get_mut(&depth.id) else {
            return Ok(Vec::new());
        };
        let deltas = demand.contains_key(&(Channel::Depth, spec.id));
        let top = demand.contains_key(&(Channel::Depth10, spec.id));
        if !deltas && !top {
            return Ok(Vec::new());
        }
        if !depth.is_snapshot() {
            match book.last_seq {
                None => return Ok(Vec::new()),
                Some(last) if depth.prev_seq != Some(last) || depth.seq <= last => {
                    log::warn!(
                        "TxFlow book gap for {}: last seq {last}, frame prevSeq {:?} seq {}; resubscribing",
                        spec.id,
                        depth.prev_seq,
                        depth.seq
                    );
                    book.last_seq = None;
                    session.resync.insert(depth.id);
                    return Ok(Vec::new());
                }
                Some(_) => {}
            }
        }
        let floor = carried.book_floors.get(&depth.id).copied().unwrap_or(0);
        if depth.is_snapshot() && depth.seq.saturating_add(book.offset) <= floor {
            book.offset = floor.saturating_add(1).saturating_sub(depth.seq);
        }
        let sequence = depth.seq.saturating_add(book.offset);
        match book.ladder.apply(&depth, spec, received) {
            Ok(batch) => {
                book.last_seq = Some(depth.seq);
                book.last_frame = Instant::now();
                let mut out = Vec::with_capacity(2);
                if let Some(mut batch) = batch {
                    carried.book_floors.insert(depth.id, sequence.max(floor));
                    batch.sequence = sequence;
                    for delta in &mut batch.deltas {
                        delta.sequence = sequence;
                    }
                    let (event, init) = (batch.ts_event, batch.ts_init);
                    if deltas {
                        out.push(Data::BookDeltas(Box::new(batch)));
                    }
                    if top
                        && let Some(depth10) = book.ladder.depth10(spec, sequence, event, init)?
                    {
                        out.push(Data::BookDepth(Box::new(depth10)));
                    }
                }
                Ok(out)
            }
            Err(error) => {
                book.ladder.reset();
                if book.last_seq.take().is_some() {
                    session.resync.insert(depth.id);
                }
                Err(error.context("waiting for a valid book snapshot"))
            }
        }
    }

    fn bbo(&self, data: &str, demand: &Demand, received: UnixNanos) -> anyhow::Result<Vec<Data>> {
        let bbo: WireBbo = serde_json::from_str(data)?;
        let spec = self.spec(bbo.coin.parse().context("non-numeric TxFlow bbo coin")?)?;
        if !demand.contains_key(&(Channel::Quotes, spec.id)) {
            return Ok(Vec::new());
        }
        Ok(bbo
            .quote(spec, received)?
            .map(Data::Quote)
            .into_iter()
            .collect())
    }

    fn trades(
        &self,
        data: &str,
        demand: &Demand,
        trades: &mut Carried,
        received: UnixNanos,
    ) -> anyhow::Result<Vec<Data>> {
        let rows: Vec<&RawValue> = serde_json::from_str(data)?;
        let mut out = Vec::with_capacity(rows.len());
        for raw in rows {
            let row: WireTrade = match serde_json::from_str(raw.get()) {
                Ok(row) => row,
                Err(error) => {
                    log::warn!("TxFlow trade quarantined: {error}");
                    continue;
                }
            };
            let spec = match row.instrument_id {
                Some(index) => self.specs.get(&index),
                None => self
                    .specs
                    .values()
                    .find(|spec| spec.id.symbol.as_str() == row.coin),
            };
            let Some(&spec) = spec else {
                log::warn!("Unknown TxFlow market on trade {}", row.tid);
                continue;
            };
            if !demand.contains_key(&(Channel::Trades, spec.id)) {
                continue;
            }
            let tick = match row
                .tick(spec, received)
                .and_then(|tick| Ok((tick, TradeKey::of(&row)?)))
            {
                Ok(tick) => tick,
                Err(error) => {
                    log::warn!(
                        "TxFlow trade {} for {} quarantined: {error:#}",
                        row.tid,
                        spec.id
                    );
                    if self.config.debug_frames {
                        log::debug!("TxFlow quarantined trade: {row:?}");
                    }
                    continue;
                }
            };
            if !trades.recent.insert(row.tid) {
                continue;
            }
            let (tick, key) = tick;
            if trades
                .marks
                .get_mut(&spec.index)
                .is_some_and(|mark| mark.take_recovered(&key))
            {
                continue;
            }
            if let Some(recovery) = trades.recovering.get_mut(&spec.index) {
                recovery.held.push(Held { key, tick });
            } else {
                trades.marks.entry(spec.index).or_default().record(&key);
                out.push(Data::Trade(tick));
            }
        }
        Ok(out)
    }

    fn recovered(
        &self,
        index: u64,
        generation: u64,
        fetched: anyhow::Result<(Vec<u8>, UnixNanos)>,
        trades: &mut Carried,
    ) -> Vec<Data> {
        if trades.owners.get(&index) != Some(&generation) {
            return Vec::new();
        }
        let Carried {
            marks, recovering, ..
        } = trades;
        let (Some(&spec), Some(mark), Some(recovery)) = (
            self.specs.get(&index),
            marks.get_mut(&index),
            recovering.get_mut(&index),
        ) else {
            return Vec::new();
        };
        let mut out = Vec::new();
        match fetched
            .and_then(|(body, received)| backfill(mark, &body, spec, &recovery.held, received))
        {
            Ok(found) => {
                if let Some(since) = found.may_miss_after {
                    log::warn!(
                        "TxFlow REST holds only the latest trades for {}; fills after {since} ms may be missing",
                        spec.id
                    );
                }
                log::info!(
                    "Recovered {} TxFlow trades for {} after reconnect",
                    found.trades.len(),
                    spec.id
                );
                out.extend(found.trades.into_iter().map(Data::Trade));
            }
            Err(error) => {
                recovery.attempts = recovery.attempts.saturating_add(1);
                if recovery.attempts < RECOVERY_ATTEMPTS {
                    log::warn!(
                        "TxFlow trade recovery for {} failed; retrying: {error:#}",
                        spec.id
                    );
                    recovery.due = Instant::now().checked_add(self.recovery_delay);
                    return Vec::new();
                }
                log::warn!(
                    "TxFlow trade recovery for {} failed; trades during the outage are missing: {error:#}",
                    spec.id
                );
            }
        }
        let released = get_atomic_clock_realtime().get_time_ns();
        for held in recovering
            .remove(&index)
            .map(|r| r.held)
            .unwrap_or_default()
        {
            mark.record(&held.key);
            let mut tick = held.tick;
            tick.ts_init = released;
            out.push(Data::Trade(tick));
        }
        out
    }

    fn contexts(
        &self,
        data: &str,
        demand: &Demand,
        received: UnixNanos,
    ) -> anyhow::Result<Vec<Data>> {
        #[derive(Deserialize)]
        struct Contexts<'a> {
            #[serde(borrow)]
            ctxs: Vec<&'a RawValue>,
        }
        let all: Contexts = serde_json::from_str(data)?;
        let mut out = Vec::new();
        for raw in all.ctxs {
            let entry: WireCtx = match serde_json::from_str(raw.get()) {
                Ok(entry) => entry,
                Err(error) => {
                    log::warn!("Invalid TxFlow market context: {error}");
                    continue;
                }
            };
            let Ok(index) = entry.coin.parse::<u64>() else {
                continue;
            };
            let Some(spec) = self.specs.get(&index) else {
                continue;
            };
            let id = spec.id;
            let mut push = |update: anyhow::Result<Option<Data>>| match update {
                Ok(Some(data)) => out.push(data),
                Ok(None) => {}
                Err(error) => log::warn!("TxFlow context for {id} quarantined: {error:#}"),
            };
            if demand.contains_key(&(Channel::Mark, id)) {
                push(entry.ctx.mark(id, received).map(|v| v.map(Data::MarkPrice)));
            }
            if demand.contains_key(&(Channel::Index, id)) {
                push(
                    entry
                        .ctx
                        .index(id, received)
                        .map(|v| v.map(Data::IndexPrice)),
                );
            }
            if demand.contains_key(&(Channel::Funding, id)) {
                push(
                    entry
                        .ctx
                        .funding(id, received)
                        .map(|v| v.map(Data::FundingRate)),
                );
            }
        }
        Ok(out)
    }
}

fn quarantined(channel: &str, data: &str, error: &anyhow::Error) -> String {
    #[derive(Deserialize)]
    struct Coin<'a> {
        coin: Option<&'a str>,
    }
    let coin = serde_json::from_str::<Coin>(data)
        .ok()
        .and_then(|row| row.coin)
        .unwrap_or("unknown market");
    format!("TxFlow {channel} message for {coin} quarantined: {error:#}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use nautilus_model::enums::BookAction;

    #[test]
    fn a_quarantine_warning_names_the_market_without_the_payload() {
        let data = r#"{"coin":"BTC-USDC","levels":[[{"px":"secret-level","sz":"1","n":1}],[]]}"#;
        let note = quarantined("l2BookDepth", data, &anyhow::anyhow!("bad level"));
        assert_eq!(
            note,
            "TxFlow l2BookDepth message for BTC-USDC quarantined: bad level"
        );
        assert!(!note.contains("secret-level"));
    }
    use tokio::{net::TcpListener, sync::mpsc};
    use tokio_tungstenite::accept_async;

    fn want(pairs: impl IntoIterator<Item = (Channel, InstrumentId)>) -> Demand {
        pairs.into_iter().map(|pair| (pair, 1)).collect()
    }

    fn btc() -> anyhow::Result<TickSpec> {
        Ok(TickSpec {
            id: crate::instrument_id("BTC-USDC")?,
            index: 1,
            tick: "0.1".parse().map_err(anyhow::Error::msg)?,
            lot: "0.0001".parse().map_err(anyhow::Error::msg)?,
        })
    }

    fn depth(kind: &str, seq: u64, prev: Option<u64>, bid: &str) -> Message {
        Message::text(
            json!({"channel":"l2BookDepth","data":{"coin":"BTC-USDC","id":1,"time":1,"seq":seq,
            "prevSeq":prev,"type":kind,"levels":[[{"px":bid,"sz":"1.0000","n":1}],[{"px":"60001.0","sz":"1.0000","n":1}]]}})
            .to_string(),
        )
    }

    fn stream(
        url_ws: String,
        sender: mpsc::UnboundedSender<DataEvent>,
    ) -> anyhow::Result<(Stream, CancellationToken)> {
        let cancel = CancellationToken::new();
        Ok((
            Stream {
                http: TxflowHttpClient::new("http://127.0.0.1:9", 1)?,
                config: TxflowDataClientConfig {
                    url_ws,
                    io_timeout_secs: 2,
                    heartbeat_secs: 1,
                    pong_timeout_secs: 1,
                    ..Default::default()
                },
                specs: HashMap::from([(1, btc()?)]),
                sender: EventSender::from(sender),
                cancel: cancel.clone(),
                connected: Arc::default(),
                recovery_delay: Duration::ZERO,
                stamps: Stamps::default(),
            },
            cancel,
        ))
    }

    async fn next_text(ws: &mut WebSocketStream<TcpStream>) -> anyhow::Result<serde_json::Value> {
        loop {
            let message = ws.next().await.context("client went away")??;
            if let Message::Text(text) = message {
                let value: serde_json::Value = serde_json::from_str(&text)?;
                if value.get("method").and_then(serde_json::Value::as_str) == Some("ping") {
                    ws.send(Message::text(r#"{"method":"PONG"}"#)).await?;
                    continue;
                }
                return Ok(value);
            }
        }
    }

    #[test]
    fn bad_context_cannot_hide_other_markets_or_prices() -> anyhow::Result<()> {
        let (sender, _events) = mpsc::unbounded_channel();
        let (stream, _) = stream(String::new(), sender)?;
        let id = btc()?.id;
        let demand = want([
            (Channel::Mark, id),
            (Channel::Index, id),
            (Channel::Funding, id),
        ]);
        let raw = r#"{"ctxs":[{"coin":"22","ctx":null},{"coin":"1","ctx":{"funding":"0.01","markPx":"bad","oraclePx":"2.0"}}]}"#;
        let rows = stream.contexts(raw, &demand, 1.into())?;
        assert!(matches!(
            rows.as_slice(),
            [Data::IndexPrice(_), Data::FundingRate(_)]
        ));
        Ok(())
    }

    #[test]
    fn rejected_delta_cannot_refresh_snapshot_deadline() -> anyhow::Result<()> {
        let spec = btc()?;
        let (sender, _events) = mpsc::unbounded_channel();
        let (stream, _) = stream(String::new(), sender)?;
        let demand = want([(Channel::Depth, spec.id)]);
        let start = Instant::now();
        let mut session = Session::new();
        session.books.insert(
            1,
            BookState {
                last_frame: start,
                ..BookState::new()
            },
        );
        let raw = r#"{"coin":"BTC-USDC","id":1,"type":"delta","seq":11,"prevSeq":10,"levels":[[],[]],"time":10}"#;
        assert_eq!(
            stream.depth(
                raw,
                &demand,
                &mut session,
                &mut Carried::default(),
                0.into()
            )?,
            Vec::<Data>::new()
        );
        assert_eq!(session.books.get(&1).context("book")?.last_frame, start);
        let invalid = r#"{"coin":"BTC-USDC","id":1,"type":"snapshot","seq":12,"prevSeq":null,"levels":[[{"px":"0","sz":"1","n":1}],[]],"time":11}"#;
        assert!(
            stream
                .depth(
                    invalid,
                    &demand,
                    &mut session,
                    &mut Carried::default(),
                    0.into()
                )
                .is_err()
        );
        assert_eq!(session.resync, BTreeSet::new());
        Ok(())
    }

    #[test]
    fn a_consumer_joining_a_live_book_gets_a_fresh_start() -> anyhow::Result<()> {
        let spec = btc()?;
        let (sender, _events) = mpsc::unbounded_channel();
        let (stream, _) = stream(String::new(), sender)?;
        let subscribed = BTreeSet::from([Wire::Depth(1)]);
        let top = Demand::from([((Channel::Depth10, spec.id), 1)]);
        let both = Demand::from([
            ((Channel::Depth10, spec.id), 1),
            ((Channel::Depth, spec.id), 2),
        ]);
        let rejoined = Demand::from([
            ((Channel::Depth10, spec.id), 1),
            ((Channel::Depth, spec.id), 3),
        ]);
        let snapshot = r#"{"coin":"BTC-USDC","id":1,"type":"snapshot","seq":5,"prevSeq":null,"levels":[[{"px":"60000.0","sz":"1","n":1}],[{"px":"60001.0","sz":"1","n":1}]],"time":1}"#;
        let next = r#"{"coin":"BTC-USDC","id":1,"type":"delta","seq":6,"prevSeq":5,"levels":[[{"px":"59000.0","sz":"1","n":1}],[]],"time":2}"#;
        for (before, after) in [(&top, &both), (&both, &rejoined)] {
            let mut session = Session::new();
            session.books.insert(1, BookState::new());
            let first = stream.depth(
                snapshot,
                before,
                &mut session,
                &mut Carried::default(),
                0.into(),
            )?;
            assert_ne!(first, Vec::<Data>::new());
            stream.share_books(before, after, &subscribed, &mut session);
            assert_eq!(session.resync, BTreeSet::from([1]));
            assert_eq!(
                stream.depth(next, after, &mut session, &mut Carried::default(), 0.into())?,
                Vec::<Data>::new()
            );
            let fresh = stream.depth(
                snapshot,
                after,
                &mut session,
                &mut Carried::default(),
                0.into(),
            )?;
            let Some(Data::BookDeltas(batch)) = fresh.first() else {
                anyhow::bail!("expected a snapshot for the new deltas consumer, got {fresh:?}");
            };
            assert_eq!(
                batch.deltas.first().map(|delta| delta.action),
                Some(BookAction::Clear)
            );
        }

        let deltas = Demand::from([((Channel::Depth, spec.id), 2)]);
        let mut session = Session::new();
        session.books.insert(1, BookState::new());
        stream.depth(
            snapshot,
            &top,
            &mut session,
            &mut Carried::default(),
            0.into(),
        )?;
        stream.share_books(&deltas, &both, &subscribed, &mut session);
        assert!(session.resync.is_empty());
        let next = stream.depth(next, &both, &mut session, &mut Carried::default(), 0.into())?;
        assert!(matches!(
            next.as_slice(),
            [Data::BookDeltas(_), Data::BookDepth(_)]
        ));
        Ok(())
    }

    #[test]
    fn book_sequences_keep_rising_when_a_new_connection_restarts_them() -> anyhow::Result<()> {
        let spec = btc()?;
        let (sender, _events) = mpsc::unbounded_channel();
        let (stream, _) = stream(String::new(), sender)?;
        let demand = Demand::from([((Channel::Depth, spec.id), 1)]);
        let frame = |kind: &str, seq: u64, prev: Option<u64>| {
            json!({"coin":"BTC-USDC","id":1,"type":kind,"seq":seq,"prevSeq":prev,"time":seq,
                "levels":[[{"px":"60000.0","sz":"1","n":1}],[{"px":"60001.0","sz":"1","n":1}]]})
            .to_string()
        };
        let mut carried = Carried::default();
        let mut published = Vec::new();
        for frames in [
            vec![frame("snapshot", 100, None), frame("delta", 101, Some(100))],
            vec![frame("snapshot", 7, None), frame("delta", 8, Some(7))],
        ] {
            let mut session = Session::new();
            session.books.insert(1, BookState::new());
            for raw in frames {
                for data in stream.depth(&raw, &demand, &mut session, &mut carried, 0.into())? {
                    if let Data::BookDeltas(batch) = data {
                        assert!(batch.deltas.iter().all(|d| d.sequence == batch.sequence));
                        published.push(batch.sequence);
                    }
                }
            }
        }
        assert_eq!(published, [100, 101, 102, 103]);
        Ok(())
    }

    #[test]
    fn a_new_trade_subscriber_does_not_inherit_the_previous_outage() -> anyhow::Result<()> {
        let spec = btc()?;
        let (sender, _events) = mpsc::unbounded_channel();
        let (stream, _) = stream(String::new(), sender)?;
        let row = json!({"coin":"BTC-USDC","instrumentId":1,"side":"B","px":"60000.0",
            "sz":"0.0010","time":100,"hash":"0x1","tid":7,"users":["0xa","0xb"]})
        .to_string();
        let wire: WireTrade = serde_json::from_str(&row)?;
        let mut trades = Carried::default();
        let first = Demand::from([((Channel::Trades, spec.id), 1)]);
        assert_eq!(stream.own_trades(&first, &mut trades), HashSet::from([1]));
        assert!(stream.own_trades(&first, &mut trades).is_empty());
        trades.recovering.entry(1).or_default().held.push(Held {
            key: TradeKey::of(&wire)?,
            tick: wire.tick(spec, 0.into())?,
        });
        let again = Demand::from([((Channel::Trades, spec.id), 2)]);
        assert_eq!(stream.own_trades(&again, &mut trades), HashSet::from([1]));
        assert!(trades.recovering.is_empty());
        let body = json!({"success":true,"code":0,"data":[serde_json::from_str::<serde_json::Value>(&row)?]});
        let stale = stream.recovered(
            1,
            1,
            Ok((serde_json::to_vec(&body)?, 5.into())),
            &mut trades,
        );
        assert_eq!(stale, Vec::<Data>::new());
        Ok(())
    }

    #[tokio::test]
    async fn sequence_gap_resubscribes_and_restarts_from_snapshot() -> anyhow::Result<()> {
        for (invalid, previous) in [(12, 13), (13, 13), (15, 14)] {
            check_gap(invalid, previous).await?;
        }
        Ok(())
    }

    async fn check_gap(invalid: u64, previous: u64) -> anyhow::Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("ws://{}", listener.local_addr()?);
        let server = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await?;
            let mut ws = accept_async(tcp).await?;
            let subscribe = next_text(&mut ws).await?;
            assert_eq!(
                subscribe,
                json!({"method":"subscribe","type":"l2BookDepth","subscription":{"type":"l2BookDepth","coin":"1"}})
            );
            ws.send(depth("snapshot", 10, None, "60000.0")).await?;
            ws.send(depth("delta", 13, Some(10), "60000.0")).await?;
            ws.send(depth("delta", invalid, Some(previous), "59999.0"))
                .await?;
            ws.send(depth("delta", 14, Some(13), "59998.0")).await?;
            let unsubscribe = next_text(&mut ws).await?;
            assert_eq!(
                unsubscribe
                    .get("method")
                    .and_then(serde_json::Value::as_str),
                Some("unsubscribe")
            );
            let again = next_text(&mut ws).await?;
            assert_eq!(
                again.get("method").and_then(serde_json::Value::as_str),
                Some("subscribe")
            );
            ws.send(depth("delta", 15, Some(14), "59997.0")).await?;
            ws.send(depth("snapshot", 15, None, "59990.0")).await?;
            while let Some(Ok(message)) = ws.next().await {
                if let Message::Text(text) = message
                    && text.contains("ping")
                {
                    ws.send(Message::text(r#"{"method":"PONG"}"#)).await?;
                }
            }
            anyhow::Ok(())
        });
        let (tx, mut events) = mpsc::unbounded_channel();
        let (stream, cancel) = stream(url, tx)?;
        let id = btc()?.id;
        let (_demand, rx) = watch::channel(want([(Channel::Depth, id)]));
        let task = tokio::spawn(stream.connect_and_run(rx).await?);
        let mut seen = Vec::new();
        while seen.len() < 3 {
            let Some(DataEvent::Data(Data::BookDeltas(batch))) =
                timeout(Duration::from_secs(5), events.recv()).await?
            else {
                anyhow::bail!("unexpected event");
            };
            let first = batch.deltas.first().context("empty batch")?;
            seen.push((batch.sequence, first.action));
        }
        assert_eq!(
            seen,
            vec![
                (10, BookAction::Clear),
                (13, BookAction::Update),
                (15, BookAction::Clear)
            ]
        );
        cancel.cancel();
        task.await?;
        server.abort();
        Ok(())
    }

    #[tokio::test]
    async fn closing_the_event_sink_stops_a_quiet_stream() -> anyhow::Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("ws://{}", listener.local_addr()?);
        let server = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await?;
            let mut ws = accept_async(tcp).await?;
            while let Some(Ok(message)) = ws.next().await {
                if message.is_text() {
                    ws.send(Message::text(r#"{"method":"PONG"}"#)).await?;
                }
            }
            anyhow::Ok(())
        });
        let (sender, events) = mpsc::unbounded_channel();
        let (stream, _cancel) = stream(url, sender)?;
        let (_demand, rx) = watch::channel(Demand::new());
        let task = tokio::spawn(stream.connect_and_run(rx).await?);
        drop(events);
        timeout(Duration::from_secs(3), task).await??;
        server.await??;
        Ok(())
    }

    #[tokio::test]
    async fn late_frames_keep_a_connection_whose_pong_is_queued() -> anyhow::Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("ws://{}", listener.local_addr()?);
        let server = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await?;
            let mut ws = accept_async(tcp).await?;
            for seq in 0..20_u64 {
                ws.send(depth("snapshot", 10 + seq, None, "60000.0"))
                    .await?;
                while let Ok(Some(Ok(_))) = timeout(Duration::from_millis(200), ws.next()).await {}
            }
            let kept = timeout(Duration::from_millis(100), listener.accept())
                .await
                .is_err();
            let reconnected = timeout(Duration::from_secs(5), listener.accept())
                .await
                .is_ok();
            anyhow::Ok((kept, reconnected))
        });
        let (tx, _events) = mpsc::unbounded_channel();
        let (stream, cancel) = stream(url, tx)?;
        let id = btc()?.id;
        let (_demand, rx) = watch::channel(want([(Channel::Depth, id)]));
        let task = tokio::spawn(stream.connect_and_run(rx).await?);
        let (kept, reconnected) = timeout(Duration::from_secs(15), server).await???;
        assert!(
            kept,
            "a connection delivering frames was dropped for a queued PONG"
        );
        assert!(reconnected, "a silent connection was not replaced");
        cancel.cancel();
        task.await?;
        Ok(())
    }

    #[tokio::test]
    async fn missing_pong_reconnects_and_resubscribes() -> anyhow::Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("ws://{}", listener.local_addr()?);
        let server = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await?;
            let mut silent = accept_async(tcp).await?;
            let first = silent.next().await.context("missing subscribe")??;
            assert!(first.to_text()?.contains("allAssetCtxs"));
            let (tcp, _) = listener.accept().await?;
            let mut second = accept_async(tcp).await?;
            let again = next_text(&mut second).await?;
            assert_eq!(
                again.get("type").and_then(serde_json::Value::as_str),
                Some("allAssetCtxs")
            );
            anyhow::Ok(())
        });
        let (tx, _events) = mpsc::unbounded_channel();
        let (stream, cancel) = stream(url, tx)?;
        let id = btc()?.id;
        let (_demand, rx) = watch::channel(want([(Channel::Mark, id), (Channel::Funding, id)]));
        let task = tokio::spawn(stream.connect_and_run(rx).await?);
        timeout(Duration::from_secs(8), server).await???;
        cancel.cancel();
        task.await?;
        Ok(())
    }

    #[tokio::test]
    async fn reconnect_backfills_outage_trades_from_rest_once() -> anyhow::Result<()> {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let now = get_atomic_clock_realtime().get_time_ns().as_u64() / 1_000_000;
        let trade = |tid: u64, time: u64, px: &str, hash: &str| {
            json!({"coin":"BTC-USDC","instrumentId":1,"side":"B","px":px,"sz":"0.0010",
                "time":time,"hash":hash,"tid":tid,"users":["0xa","0xb"]})
        };
        let (a, b, c) = (
            trade(1, now + 10, "60000.0", "0xa"),
            trade(2, now + 20, "60001.0", "0xb"),
            trade(3, now + 30, "60002.0", "0xc"),
        );
        let mut rest = vec![c.clone(), b.clone(), a.clone()];
        for (row, tid) in rest.iter_mut().zip([9003, 9002, 9001]) {
            row["tid"] = json!(tid);
        }
        let body = json!({"success":true,"code":0,"data":rest}).to_string();
        let http = TcpListener::bind("127.0.0.1:0").await?;
        let url_http = format!("http://{}", http.local_addr()?);
        let http_task = tokio::spawn(async move {
            let (mut socket, _) = http.accept().await?;
            let mut request = Vec::new();
            while !request.ends_with(b"}") {
                anyhow::ensure!(socket.read_buf(&mut request).await? > 0, "short request");
            }
            anyhow::ensure!(String::from_utf8_lossy(&request).contains(r#""type":"trades""#));
            let reply = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            socket.write_all(reply.as_bytes()).await?;
            anyhow::Ok(())
        });
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("ws://{}", listener.local_addr()?);
        let server = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await?;
            let mut first = accept_async(tcp).await?;
            next_text(&mut first).await?;
            first
                .send(Message::text(
                    json!({"channel":"trades","data":[a]}).to_string(),
                ))
                .await?;
            first.close(None).await?;
            let (tcp, _) = listener.accept().await?;
            let mut second = accept_async(tcp).await?;
            next_text(&mut second).await?;
            second
                .send(Message::text(
                    json!({"channel":"trades","data":[c]}).to_string(),
                ))
                .await?;
            while let Some(Ok(message)) = second.next().await {
                if message.to_text().is_ok_and(|text| text.contains("ping")) {
                    second.send(Message::text(r#"{"method":"PONG"}"#)).await?;
                }
            }
            anyhow::Ok(())
        });
        let (tx, mut events) = mpsc::unbounded_channel();
        let (mut stream, cancel) = stream(url, tx)?;
        stream.http = TxflowHttpClient::new(&url_http, 2)?;
        stream.recovery_delay = Duration::from_millis(200);
        let id = btc()?.id;
        let (_demand, rx) = watch::channel(want([(Channel::Trades, id)]));
        let task = tokio::spawn(stream.connect_and_run(rx).await?);
        let mut ids = Vec::new();
        let mut inits = Vec::new();
        while ids.len() < 3 {
            let Some(DataEvent::Data(Data::Trade(tick))) =
                timeout(Duration::from_secs(8), events.recv()).await?
            else {
                anyhow::bail!("unexpected event");
            };
            ids.push(tick.trade_id.to_string());
            inits.push(tick.ts_init);
        }
        assert_eq!(ids, ["1", "9002", "3"]);
        assert!(inits.is_sorted(), "replay would reorder {ids:?}: {inits:?}");
        assert!(
            timeout(Duration::from_millis(300), events.recv())
                .await
                .is_err()
        );
        http_task.await??;
        cancel.cancel();
        task.await?;
        server.abort();
        Ok(())
    }

    #[tokio::test]
    async fn trades_dedupe_by_tid_and_misfits_are_quarantined() -> anyhow::Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("ws://{}", listener.local_addr()?);
        let trade = |tid: u64, px: &str| {
            json!({"coin":"BTC-USDC","symbol":"BTC-USDC","instrumentId":1,"side":"B","px":px,
                "sz":"0.0001","time":1,"hash":"0x","tid":tid,"users":["0xa","0xb"]})
        };
        let frames = vec![
            json!({"channel":"trades","data":[trade(1, "60000.0"), {"tid":"bad row"}, trade(2, "60000.05")]}),
            json!({"channel":"trades","data":[trade(1, "60000.0")]}),
            json!({"channel":"trades","data":[{"instrumentId":9999, "coin":"UNKNOWN-USDC", "tid":99, "side":"A", "px":"1", "sz":"1", "time":1,"hash":"0x"},trade(3, "60000.1")]}),
            json!({"channel":"trades","data":[{"coin":"BTC-USDC","tid":4,"side":"A","px":"60001.0","sz":"0.0001","time":1,"hash":"0x"}]}),
        ];
        let server = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await?;
            let mut ws = accept_async(tcp).await?;
            next_text(&mut ws).await?;
            for frame in frames {
                ws.send(Message::text(frame.to_string())).await?;
            }
            while let Some(Ok(_)) = ws.next().await {}
            anyhow::Ok(())
        });
        let (tx, mut events) = mpsc::unbounded_channel();
        let (stream, cancel) = stream(url, tx)?;
        let id = btc()?.id;
        let (_demand, rx) = watch::channel(want([(Channel::Trades, id)]));
        let task = tokio::spawn(stream.connect_and_run(rx).await?);
        for expected in ["1", "3", "4"] {
            let Some(DataEvent::Data(Data::Trade(tick))) =
                timeout(Duration::from_secs(5), events.recv()).await?
            else {
                anyhow::bail!("missing trade {expected}");
            };
            assert_eq!(tick.trade_id.as_str(), expected);
        }
        cancel.cancel();
        task.await?;
        server.abort();
        Ok(())
    }
}
