//! Public GRVT market-data socket (`/ws/full`, JSON-RPC `subscribe`).
//!
//! Nautilus channels map onto four venue streams: depth to `v1.book.d@<rate>` (full-depth
//! snapshot, then deltas), trades to `v1.trade@<snapshot>`, quotes/mark/index to the raw
//! `v1.mini.d@0` and funding to `v1.ticker.d@1000`. Every subscribe asks for global sequence
//! numbers, and each subscription only accepts the reply to its latest request id. A subscription
//! times out when a reply or declared snapshot frame is overdue: one I/O timeout, or
//! three for a trade snapshot, which the venue may pace over many seconds.
//!
//! State is kept per `(stream, instrument)` and survives reconnects; the socket only holds the
//! sequencing of its own subscriptions. Every frame turns into effects (publish, resubscribe one
//! subscription, or fill a trade hole), and published data passes one demand filter.
//! - Demand carries a generation per book and trade subscription. Retiring a subscription, when
//!   demand drops it or its generation changes, is the only reset: a release and re-request that
//!   coalesce into one demand change, or happen during reconnect backoff, still start from a new
//!   snapshot and a new trade watermark. A reconnect keeps everything else, so trades recover.
//! - A broken `prev_sequence_number` chain, a delta before the declared snapshot is complete, a
//!   book, mini, ticker or live trade payload that does not decode, a book batch that would leave
//!   the local book crossed, or a book snapshot anchored below the last published sequence
//!   resubscribes only that subscription on the same socket, before anything from the rejected
//!   frame is published. Its next snapshot replaces the state (a book restarts with a Clear) and a
//!   trade snapshot recovers missed prints. Other subscriptions keep streaming.
//! - Trade snapshot prints are held until the snapshot completes. If it leaves a hole (see
//!   `TradeWatermark`), the hole is fetched from `trade_history` (up to `MAX_FILL` prints) and
//!   published first. Recovered and held prints share the release timestamp so a replay cannot
//!   see a held trade before recovery finishes. The socket emits them in trade ID order. A
//!   failed fill is counted and the held prints are published. A misfit trade snapshot payload
//!   counts toward the declared snapshot and invalidates the recording. A definition change
//!   rewinds pending recovery to its original anchor and invalidates old REST completions.
//! - A refresh hands the feed changed and delisted markets. The feed swaps the spec, publishes the
//!   new definition, then resubscribes that market; a delisted market is unsubscribed.
//! - After three immediate retries in a minute, pause just that book. Ignore its frames and
//!   replies until the health tick sends a fresh request. Retry delays grow from 1 to 30 seconds.
//!   Retiring demand cancels the retry. A timeout on a book retry stays local. Initial timeouts,
//!   repeated non-book failures, heartbeat failures and transport errors reconnect the socket.
//!   Set `debug_frames` to log every raw frame.
//!
//! Auxiliary sockets share only selected depth demand. Each validates its own L2
//! book. The first matching continuation wins, even when the primary is reconnecting.
//! GRVT gateways can assign different global sequences to identical batches. Match
//! on exchange event nanoseconds and exact L2 state. Require the winning raw sequence
//! to advance too. Never synthesize sequence numbers or stitch unmatched deltas.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    sync::{Arc, Mutex},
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
use nautilus_network::backoff::ExponentialBackoff;
use nt_dex_support::arbitration::{Cursor, Decision, FirstValid};
use serde_json::{Value, json};
use tokio::{
    net::TcpStream,
    sync::{mpsc, watch},
    time::{Instant, interval, sleep, timeout},
};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async, tungstenite::Message};
use tokio_util::sync::CancellationToken;

use crate::{
    common::Specs,
    config::GrvtDataClientConfig,
    http::GrvtHttpClient,
    parse::{
        self, Channel, Funding, Listing, Stream, SubscribeResult, TickSpec, TopOfBook, WireBook,
        WireTrade,
    },
    sync::{Selector, Step, TradeHole, TradeWatermark},
};

const MAX_RESYNCS: usize = 3;
const RESYNC_WINDOW: Duration = Duration::from_mins(1);
const TRADE_SNAPSHOT_IDLE_FACTOR: u32 = 3;
const MAX_FILL: usize = 50_000;
const STABLE_CONNECTION: Duration = Duration::from_secs(30);

pub(crate) type Demand = BTreeMap<(Channel, InstrumentId), u64>;
type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;
type Key = (Stream, InstrumentId);
type Wire = BTreeMap<Key, u64>;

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

enum Effect {
    Publish(Data),
    Resync(Key, String),
    Fill(Key, u64, TradeHole),
}

impl Stream {
    fn idle_limit(self, io_timeout: Duration) -> Duration {
        match self {
            Self::Trade => io_timeout.saturating_mul(TRADE_SNAPSHOT_IDLE_FACTOR),
            _ => io_timeout,
        }
    }

    fn selector_suffix(self, config: &GrvtDataClientConfig) -> u16 {
        match self {
            Self::Book => config.book_rate_ms,
            Self::Trade => config.trade_snapshot,
            Self::Mini => 0,
            Self::Ticker => 1000,
        }
    }
}

fn channel(data: &Data) -> Option<Channel> {
    Some(match data {
        Data::Trade(_) => Channel::Trades,
        Data::BookDeltas(_) => Channel::Depth,
        Data::Quote(_) => Channel::Quotes,
        Data::MarkPrice(_) => Channel::Mark,
        Data::IndexPrice(_) => Channel::Index,
        Data::FundingRate(_) => Channel::Funding,
        _ => return None,
    })
}

#[derive(Debug, Default)]
struct Trades {
    watermark: TradeWatermark,
    checkpoint: Option<TradeWatermark>,
    losses: nt_dex_support::quality::Quarantined,
    held: Vec<TradeTick>,
    filling: bool,
}

impl Trades {
    fn live(&mut self, key: parse::TradeKey, tick: TradeTick) -> Option<TradeTick> {
        if !self.watermark.live(key, tick.ts_event) {
            return None;
        }
        if self.filling {
            self.held.push(tick);
            return None;
        }
        Some(tick)
    }

    fn subscribed(&mut self, at: UnixNanos) {
        self.watermark.subscribed(at);
        self.checkpoint
            .get_or_insert_with(|| self.watermark.clone());
    }

    fn revised(&mut self) {
        if let Some(previous) = self.checkpoint.take() {
            self.watermark = previous;
        }
        self.held.clear();
        self.filling = false;
    }

    fn complete(&mut self, key: Key, generation: u64) -> Vec<Effect> {
        let hole = self.watermark.complete();
        match hole {
            Some(hole) if self.filling => {
                self.losses.gap();
                log::warn!("GRVT {} trade hole {hole:?} opened during a fill", key.1);
                Vec::new()
            }
            Some(hole) => {
                self.filling = true;
                vec![Effect::Fill(key, generation, hole)]
            }
            None if self.filling => Vec::new(),
            None => self.release(Vec::new()),
        }
    }

    fn release(&mut self, recovered: Vec<TradeTick>) -> Vec<Effect> {
        self.filling = false;
        self.checkpoint = None;
        let released = get_atomic_clock_realtime().get_time_ns();
        recovered
            .into_iter()
            .chain(std::mem::take(&mut self.held))
            .map(|mut tick| {
                tick.ts_init = released;
                Effect::Publish(Data::Trade(tick))
            })
            .collect()
    }

    fn filled(
        &mut self,
        id: InstrumentId,
        hole: TradeHole,
        rows: anyhow::Result<Vec<TradeTick>>,
    ) -> Vec<Effect> {
        let missed = match rows {
            Ok(mut rows) => {
                if rows.len() >= MAX_FILL {
                    self.losses.gap();
                    log::warn!("GRVT {id} trade hole {hole:?} exceeds {MAX_FILL} trades");
                }
                rows.retain(|tick| {
                    parse::trade_key(tick.trade_id.as_str())
                        .is_ok_and(|key| hole.contains(key, tick.ts_event))
                });
                log::info!(
                    "GRVT {id} recovered {} trades from trade_history",
                    rows.len()
                );
                rows
            }
            Err(error) => {
                self.losses.gap();
                log::warn!("GRVT {id} trade hole {hole:?} not filled: {error:#}");
                Vec::new()
            }
        };
        self.release(missed)
    }
}

enum Kind {
    Book(Option<OrderBook>),
    Trade(Trades),
    Mini(TopOfBook),
    Ticker(Funding),
}

struct State {
    generation: u64,
    kind: Kind,
}

struct Inbound<'a> {
    feed: &'a str,
    snapshot: Option<bool>,
    sequence: u64,
    spec: TickSpec,
    received: UnixNanos,
}

impl State {
    fn new(stream: Stream, generation: u64, losses: &nt_dex_support::quality::Quarantined) -> Self {
        let kind = match stream {
            Stream::Book => Kind::Book(None),
            Stream::Trade => Kind::Trade(Trades {
                losses: losses.clone(),
                ..Trades::default()
            }),
            Stream::Mini => Kind::Mini(TopOfBook::default()),
            Stream::Ticker => Kind::Ticker(Funding::default()),
        };
        Self { generation, kind }
    }

    fn apply(
        &mut self,
        frame: &Inbound<'_>,
        wants: impl Fn(Channel) -> bool,
        published: &mut HashMap<InstrumentId, u64>,
        out: &mut Vec<Effect>,
    ) -> anyhow::Result<Option<UnixNanos>> {
        let Inbound {
            feed,
            snapshot,
            sequence,
            spec,
            received,
        } = *frame;
        match &mut self.kind {
            Kind::Trade(state) => {
                let trade: WireTrade = serde_json::from_str(feed)?;
                let (key, tick) = (trade.key()?, trade.tick(spec, received)?);
                if snapshot.is_some() {
                    if state.watermark.offer(key, tick.ts_event) {
                        state.held.push(tick);
                    }
                } else if let Some(tick) = state.live(key, tick) {
                    out.push(Effect::Publish(Data::Trade(tick)));
                }
            }
            Kind::Mini(top) => {
                out.extend(
                    top.apply(feed, snapshot.is_some(), spec, wants, received)?
                        .into_iter()
                        .map(Effect::Publish),
                );
            }
            Kind::Ticker(funding) => {
                if let Some(rate) = funding.apply(feed, snapshot.is_some(), spec, received)? {
                    out.push(Effect::Publish(Data::FundingRate(rate)));
                }
            }
            Kind::Book(book) => {
                let wire: WireBook = serde_json::from_str(feed)?;
                let deltas = if snapshot.is_some() {
                    if let Some(&last) = published.get(&spec.id) {
                        anyhow::ensure!(
                            sequence >= last,
                            "snapshot at {sequence} is behind published sequence {last}"
                        );
                    }
                    *book = Some(OrderBook::new(spec.id, BookType::L2_MBP));
                    Some(wire.snapshot(spec, sequence, received)?)
                } else {
                    wire.update(spec, sequence, received)?
                };
                let Some(deltas) = deltas else {
                    return Ok(Some(wire.event()?));
                };
                let book = book
                    .as_mut()
                    .context("GRVT book delta without a local book")?;
                book.apply_deltas(&deltas)?;
                if let (Some(bid), Some(ask)) = (book.best_bid_price(), book.best_ask_price()) {
                    anyhow::ensure!(
                        bid < ask,
                        "batch would cross the book: bid {bid} >= ask {ask}"
                    );
                }
                published.insert(spec.id, deltas.sequence);
                let event = deltas.ts_event;
                out.push(Effect::Publish(Data::BookDeltas(Box::new(deltas))));
                return Ok(Some(event));
            }
        }
        Ok(None)
    }

    fn complete(&mut self, key: Key) -> Vec<Effect> {
        match &mut self.kind {
            Kind::Trade(trades) => trades.complete(key, self.generation),
            _ => Vec::new(),
        }
    }
}

struct Fill {
    key: Key,
    generation: u64,
    hole: TradeHole,
    rows: anyhow::Result<Vec<TradeTick>>,
}

type Levels = Vec<(
    Option<nautilus_model::enums::OrderSide>,
    nautilus_model::types::Price,
    nautilus_model::types::Quantity,
)>;

struct Race {
    generation: u64,
    floor: Option<(u64, u64)>,
    copies: FirstValid<Levels>,
}

impl Race {
    fn new(generation: u64, floor: Option<(u64, u64)>) -> Self {
        Self {
            generation,
            floor,
            copies: FirstValid::new(Duration::from_secs(2)),
        }
    }

    fn reset(&mut self, generation: u64) {
        *self = Self::new(generation, self.floor);
    }
}

struct Races {
    books: Mutex<HashMap<InstrumentId, Race>>,
    revised: watch::Sender<()>,
}

impl Races {
    fn new() -> Self {
        Self {
            books: Mutex::default(),
            revised: watch::channel(()).0,
        }
    }

    fn invalidate(&self, id: InstrumentId) -> anyhow::Result<()> {
        if let Some(race) = self
            .books
            .lock()
            .map_err(|_| anyhow::anyhow!("book race poisoned"))?
            .get_mut(&id)
        {
            race.reset(race.generation);
        }
        self.revised.send_replace(());
        Ok(())
    }

    fn stalled(&self, conn: &Connection, out: &mut Vec<Effect>) -> anyhow::Result<()> {
        let books = self
            .books
            .lock()
            .map_err(|_| anyhow::anyhow!("book race poisoned"))?;
        for (&id, race) in books.iter() {
            let key = (Stream::Book, id);
            if let Some(sub) = conn.subscriptions.get(&key)
                && race.copies.needs_snapshot(&sub.cursor, Instant::now())
            {
                out.push(Effect::Resync(key, "no aligned copy advanced".to_owned()));
            }
        }
        Ok(())
    }

    fn offer(
        &self,
        cursor: &mut Cursor,
        generation: u64,
        frame: &Inbound<'_>,
        book: &OrderBook,
        event: UnixNanos,
    ) -> anyhow::Result<Decision> {
        let levels = book
            .bids(None)
            .chain(book.asks(None))
            .flat_map(|level| {
                level
                    .iter()
                    .map(|order| (order.side, order.price, order.size))
            })
            .collect();
        let mut books = self
            .books
            .lock()
            .map_err(|_| anyhow::anyhow!("book race poisoned"))?;
        let race = books
            .entry(frame.spec.id)
            .or_insert_with(|| Race::new(generation, None));
        if generation < race.generation {
            return Ok(Decision::Wait);
        }
        if generation > race.generation {
            race.reset(generation);
        }
        let position = event.as_u64();
        let snapshot = frame.snapshot.is_some();
        if race.copies.position().is_none_or(|last| position > last)
            && race.floor.is_some_and(|(time, floor)| {
                position < time || frame.sequence < floor || (!snapshot && frame.sequence == floor)
            })
        {
            if race.copies.position().is_none() {
                return Ok(Decision::Resubscribe);
            }
            cursor.defer(position);
            return Ok(Decision::Wait);
        }
        let decision = race
            .copies
            .offer(cursor, position, snapshot, levels, Instant::now());
        if decision == Decision::Publish {
            race.floor = Some((position, frame.sequence));
        }
        Ok(decision)
    }
}

struct Streams {
    lane: usize,
    wins: u64,
    duplicates: u64,
    replica: bool,
    races: Arc<Races>,
    revision: u64,
    states: HashMap<Key, State>,
    active: Wire,
    published: HashMap<InstrumentId, u64>,
    fills: (mpsc::UnboundedSender<Fill>, mpsc::UnboundedReceiver<Fill>),
}

impl Default for Streams {
    fn default() -> Self {
        Self {
            lane: 0,
            wins: 0,
            duplicates: 0,
            replica: false,
            races: Arc::new(Races::new()),
            revision: 0,
            states: HashMap::new(),
            active: Wire::new(),
            published: HashMap::new(),
            fills: mpsc::unbounded_channel(),
        }
    }
}

impl Streams {
    fn next_revision(&mut self) -> anyhow::Result<u64> {
        self.revision = self
            .revision
            .checked_add(1)
            .context("GRVT revision overflow")?;
        Ok(self.revision)
    }

    fn revised(&mut self, id: InstrumentId) -> anyhow::Result<()> {
        let revision = self.next_revision()?;
        if let Some(state) = self.states.get_mut(&(Stream::Trade, id))
            && let Kind::Trade(trades) = &mut state.kind
        {
            state.generation = revision;
            trades.revised();
        }
        Ok(())
    }

    fn filled(&mut self, fill: Fill) -> Vec<Effect> {
        match self.states.get_mut(&fill.key) {
            Some(State {
                generation,
                kind: Kind::Trade(trades),
            }) if *generation == fill.generation && trades.filling => {
                trades.filled(fill.key.1, fill.hole, fill.rows)
            }
            _ => Vec::new(),
        }
    }
}

struct Subscription {
    cursor: Cursor,
    selector: Selector,
    progress: Instant,
}

#[derive(Default)]
struct Connection {
    request: u64,
    subscriptions: HashMap<Key, Subscription>,
    resyncs: HashMap<Key, Vec<Instant>>,
    retry_at: HashMap<Key, Instant>,
}

impl Connection {
    fn next_request(&mut self) -> u64 {
        self.request = self.request.wrapping_add(1);
        self.request
    }

    fn retire(&mut self, key: &Key) {
        self.subscriptions.remove(key);
        self.resyncs.remove(key);
        self.retry_at.remove(key);
    }

    fn due_books(&mut self, now: Instant) -> Vec<Key> {
        self.retry_at
            .extract_if(|_, at| *at <= now)
            .map(|(key, _)| key)
            .collect()
    }

    fn overdue(&self, io_timeout: Duration) -> Option<Key> {
        self.subscriptions
            .iter()
            .find(|((stream, _), sub)| {
                sub.selector.awaiting() && sub.progress.elapsed() >= stream.idle_limit(io_timeout)
            })
            .map(|(key, _)| *key)
    }
}

fn key_of(stream: Stream, selector: &str) -> Option<Key> {
    crate::instrument_id(parse::selector_instrument(selector))
        .ok()
        .map(|id| (stream, id))
}

fn rpc(method: &str, request: u64, stream: Stream, selectors: &[String]) -> Value {
    let mut params = json!({"stream": stream.wire(), "selectors": selectors});
    if method == "subscribe"
        && let Some(params) = params.as_object_mut()
    {
        params.insert("use_global_sequence_number".into(), json!(true));
    }
    json!({"jsonrpc": "2.0", "method": method, "id": request, "params": params})
}

impl Feed {
    fn selector(&self, (stream, id): Key) -> String {
        format!("{}@{}", id.symbol, stream.selector_suffix(&self.config))
    }

    fn spec(&self, id: InstrumentId) -> anyhow::Result<TickSpec> {
        self.instruments
            .get(id.symbol.as_str())?
            .with_context(|| format!("unknown GRVT instrument {id}"))
    }

    fn emit(&self, data: Data) -> anyhow::Result<()> {
        self.sender
            .send(DataEvent::Data(data))
            .map_err(|_| anyhow::anyhow!("GRVT data receiver closed"))
    }

    fn wanted(&self, demand: &Demand) -> anyhow::Result<Wire> {
        self.instruments.read(|specs| {
            let mut wire = Wire::new();
            for (&(channel, id), &generation) in demand {
                if !specs.contains_key(id.symbol.as_str()) {
                    continue;
                }
                let generation = match channel {
                    Channel::Depth | Channel::Trades => generation,
                    _ => 0,
                };
                let slot = wire.entry((channel.stream(), id)).or_default();
                *slot = (*slot).max(generation);
            }
            wire
        })
    }

    fn apply(&self, update: Refresh) -> anyhow::Result<Vec<InstrumentId>> {
        self.instruments.write(|specs| {
            for row in &update.changed {
                specs.insert(row.spec.id.symbol.to_string(), row.spec);
            }
            for id in &update.removed {
                specs.remove(id.symbol.as_str());
            }
        })?;
        let mut ids = Vec::new();
        for row in update.changed {
            ids.push(row.spec.id);
            self.emit(row.instrument.into())?;
        }
        Ok(ids)
    }

    fn refresh(&self, update: Refresh, streams: &Streams) -> anyhow::Result<Vec<InstrumentId>> {
        for id in update
            .changed
            .iter()
            .map(|row| row.spec.id)
            .chain(update.removed.iter().copied())
        {
            if self.redundant(id) {
                streams.races.invalidate(id)?;
            }
        }
        self.apply(update)
    }

    async fn open(&self) -> anyhow::Result<Socket> {
        Ok(timeout(
            Duration::from_secs(self.config.io_timeout_secs),
            connect_async(&self.config.url_ws),
        )
        .await??
        .0)
    }

    fn redundant(&self, id: InstrumentId) -> bool {
        self.config.connections > 1
            && self
                .config
                .redundant_books
                .iter()
                .any(|name| name == id.symbol.as_str())
    }

    fn replicas_wanted(&self, demand: &Demand) -> bool {
        demand
            .keys()
            .any(|&(channel, id)| channel == Channel::Depth && self.redundant(id))
    }

    pub(crate) async fn connect_and_run(
        self,
        rx: watch::Receiver<Demand>,
        refresh: mpsc::UnboundedReceiver<Refresh>,
    ) -> anyhow::Result<impl Future<Output = ()> + Send> {
        let first = self.open().await?;
        let backoff = || {
            ExponentialBackoff::new(
                Duration::from_secs(1),
                Duration::from_secs(30),
                2.0,
                0,
                false,
            )
        };
        let count = if self.config.redundant_books.is_empty() {
            1
        } else {
            self.config.connections
        };
        let delays = (0..count)
            .map(|_| backoff())
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Box::pin(async move {
            let races = Arc::new(Races::new());
            let mut primary = Some((first, refresh));
            let lanes = delays.into_iter().enumerate().map(|(lane, delay)| {
                let (socket, updates) = match primary.take() {
                    Some((socket, updates)) => (Some(socket), updates),
                    None => (None, mpsc::unbounded_channel().1),
                };
                let streams = Streams {
                    lane,
                    replica: lane != 0,
                    races: races.clone(),
                    ..Streams::default()
                };
                self.run_lane(socket, rx.clone(), updates, streams, delay)
            });
            nt_dex_support::session::supervise(&self.cancel, lanes).await;
        }))
    }

    async fn run_lane(
        &self,
        mut socket: Option<Socket>,
        mut rx: watch::Receiver<Demand>,
        mut refresh: mpsc::UnboundedReceiver<Refresh>,
        mut streams: Streams,
        mut backoff: ExponentialBackoff,
    ) {
        let replica = streams.replica;
        let races = streams.races.clone();
        let mut revised = races.revised.subscribe();
        let lane = streams.lane;
        loop {
            if rx.has_changed().is_err() {
                return;
            }
            if replica && rx.wait_for(|d| self.replicas_wanted(d)).await.is_err() {
                return;
            }
            revised.borrow_and_update();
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
                biased;
                _ = revised.changed(), if replica => continue,
                result = run => match result {
                    Ok(()) if replica => continue,
                    Ok(()) => return,
                    Err(error) => log::warn!("GRVT public feed interrupted (replica={replica}, lane={lane}): {error:#}"),
                }
            }
            if started.elapsed() >= STABLE_CONNECTION {
                backoff.reset();
            }
            sleep(backoff.next_duration()).await;
        }
    }

    async fn send(&self, ws: &mut Socket, frame: Value) -> anyhow::Result<()> {
        timeout(
            Duration::from_secs(self.config.io_timeout_secs),
            ws.send(Message::text(frame.to_string())),
        )
        .await??;
        Ok(())
    }

    fn begin(key: Key, request: u64, conn: &mut Connection, streams: &mut Streams) {
        let mut selector = Selector::default();
        selector.requested(request);
        conn.subscriptions.insert(
            key,
            Subscription {
                cursor: Cursor::default(),
                selector,
                progress: Instant::now(),
            },
        );
        if let Some(State {
            kind: Kind::Trade(trades),
            ..
        }) = streams.states.get_mut(&key)
        {
            trades.subscribed(get_atomic_clock_realtime().get_time_ns());
        }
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
        if streams.replica {
            wanted.retain(|&(stream, id), _| stream == Stream::Book && self.redundant(id));
        }
        let stale: Vec<Key> = streams
            .active
            .iter()
            .filter(|&(key, generation)| wanted.get(key) != Some(generation))
            .map(|(key, _)| *key)
            .collect();
        let added: Vec<Key> = wanted
            .iter()
            .filter(|&(key, generation)| fresh || streams.active.get(key) != Some(generation))
            .map(|(key, _)| *key)
            .collect();
        for key in &stale {
            streams.states.remove(key);
            conn.retire(key);
        }
        for key in &added {
            let generation = streams.next_revision()?;
            streams
                .states
                .entry(*key)
                .or_insert_with(|| State::new(key.0, generation, &self.config.quarantined));
        }
        for (method, keys) in [("unsubscribe", &stale), ("subscribe", &added)] {
            if fresh && method == "unsubscribe" {
                continue;
            }
            let mut by_stream = BTreeMap::<Stream, Vec<Key>>::new();
            for &key in keys {
                by_stream.entry(key.0).or_default().push(key);
            }
            for (stream, keys) in by_stream {
                let request = conn.next_request();
                if method == "subscribe" {
                    for &key in &keys {
                        Self::begin(key, request, conn, streams);
                    }
                }
                let selectors: Vec<String> = keys.iter().map(|&key| self.selector(key)).collect();
                self.send(ws, rpc(method, request, stream, &selectors))
                    .await?;
            }
        }
        streams.active = wanted;
        Ok(())
    }

    async fn resync(
        &self,
        ws: &mut Socket,
        key: Key,
        reason: &str,
        conn: &mut Connection,
        streams: &mut Streams,
    ) -> anyhow::Result<()> {
        let selector = self.selector(key);
        let recent = conn.resyncs.entry(key).or_default();
        recent.retain(|at| at.elapsed() < RESYNC_WINDOW);
        let now = Instant::now();
        recent.push(now);
        if key.0 == Stream::Book && recent.len() > MAX_RESYNCS {
            let step = recent.len().saturating_sub(MAX_RESYNCS.saturating_add(1));
            let delay = Duration::from_secs(2_u64.saturating_pow(u32::try_from(step)?).min(30));
            conn.subscriptions.remove(&key);
            conn.retry_at.insert(
                key,
                now.checked_add(delay)
                    .context("invalid book retry deadline")?,
            );
            log::warn!("GRVT book {selector}: {reason}; isolated retry in {delay:?}");
            return Ok(());
        }
        anyhow::ensure!(
            recent.len() <= MAX_RESYNCS,
            "GRVT {} {selector} resynchronized {} times within a minute: {reason}",
            key.0.wire(),
            recent.len()
        );
        log::warn!("GRVT {} {selector}: {reason}; resubscribing", key.0.wire());
        self.resubscribe(ws, key, conn, streams).await
    }

    async fn resubscribe(
        &self,
        ws: &mut Socket,
        key: Key,
        conn: &mut Connection,
        streams: &mut Streams,
    ) -> anyhow::Result<()> {
        let selector = self.selector(key);
        let request = conn.next_request();
        Self::begin(key, request, conn, streams);
        self.send(ws, rpc("subscribe", request, key.0, &[selector]))
            .await
    }

    fn fill(
        &self,
        key: Key,
        generation: u64,
        hole: TradeHole,
        streams: &Streams,
    ) -> anyhow::Result<()> {
        log::warn!(
            "GRVT {} trade snapshot left a hole {hole:?}; filling from trade_history",
            key.1
        );
        let spec = self.instruments.get(key.1.symbol.as_str())?;
        let http = self.http.clone();
        let done = streams.fills.0.clone();
        let cancel = self.cancel.clone();
        tokio::spawn(async move {
            let fetch = async {
                match spec {
                    Some(spec) => {
                        http.trades(spec, Some(hole.from), Some(hole.before.1), Some(MAX_FILL))
                            .await
                    }
                    None => Err(anyhow::anyhow!("GRVT {} was delisted", key.1)),
                }
            };
            let rows = tokio::select! {
                () = cancel.cancelled() => return,
                result = fetch => result,
            };
            drop(done.send(Fill {
                key,
                generation,
                hole,
                rows,
            }));
        });
        Ok(())
    }

    async fn effects(
        &self,
        ws: &mut Socket,
        demand: &Demand,
        effects: &mut Vec<Effect>,
        conn: &mut Connection,
        streams: &mut Streams,
    ) -> anyhow::Result<()> {
        let mut resynced = BTreeSet::new();
        for effect in effects.drain(..) {
            match effect {
                Effect::Publish(data) => {
                    let wanted = channel(&data).is_none_or(|channel| {
                        demand.contains_key(&(channel, data.instrument_id()))
                    });
                    if wanted {
                        self.emit(data)?;
                    }
                }
                Effect::Resync(key, reason) => {
                    if resynced.insert(key) {
                        self.config.quarantined.reset();
                        self.resync(ws, key, &reason, conn, streams).await?;
                    }
                }
                Effect::Fill(key, generation, hole) => self.fill(key, generation, hole, streams)?,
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
        let mut report = Instant::now();
        let mut ping_id = 0_u64;
        let mut conn = Connection::default();
        while let Ok(update) = refresh.try_recv() {
            for id in self.refresh(update, streams)? {
                streams.revised(id)?;
            }
        }
        let mut demand = rx.borrow_and_update().clone();
        if streams.replica && !self.replicas_wanted(&demand) {
            return Ok(());
        }
        self.sync(&mut ws, &demand, true, &mut conn, streams)
            .await?;
        let mut effects = Vec::new();
        loop {
            tokio::select! {
                biased;
                change = rx.changed() => {
                    if change.is_err() {
                        return Ok(());
                    }
                    demand = rx.borrow_and_update().clone();
                    if streams.replica && !self.replicas_wanted(&demand) {
                        return Ok(());
                    }
                    self.sync(&mut ws, &demand, false, &mut conn, streams).await?;
                }
                Some(fill) = streams.fills.1.recv() => effects = streams.filled(fill),
                Some(update) = refresh.recv() => {
                    let changed = self.refresh(update, streams)?;
                    for &id in &changed { streams.revised(id)?; }
                    self.sync(&mut ws, &demand, false, &mut conn, streams).await?;
                    effects = changed
                        .iter()
                        .flat_map(|&id| Stream::ALL.map(|stream| (stream, id)))
                        .filter(|key| conn.subscriptions.contains_key(key))
                        .map(|key| Effect::Resync(key, "instrument definition changed".to_owned()))
                        .collect();
                }
                _ = health.tick() => {
                    if report.elapsed() >= Duration::from_secs(60) {
                        log::info!("GRVT depth lane={} wins={} duplicates={}", streams.lane, streams.wins, streams.duplicates);
                        report = Instant::now();
                    }
                    streams.races.stalled(&conn, &mut effects)?;
                    if let Some(key) = conn.overdue(io_timeout) {
                        if key.0 != Stream::Book || !conn.resyncs.contains_key(&key) {
                            anyhow::bail!("GRVT {} acknowledgement or snapshot timeout for {}", key.0.wire(), self.selector(key));
                        }
                        effects.push(Effect::Resync(key, "book retry timed out".to_owned()));
                    }
                    for key in conn.due_books(Instant::now()) {
                        self.resubscribe(&mut ws, key, &mut conn, streams).await?;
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
                    match incoming.context("GRVT stream closed")?? {
                        Message::Text(text) => self.frame(&text, &demand, &mut conn, streams, &mut effects)?,
                        Message::Pong(payload) if payload.as_ref() == ping_id.to_be_bytes() => awaiting_pong = false,
                        Message::Close(frame) => anyhow::bail!("GRVT closed connection: {frame:?}"),
                        Message::Ping(_) => timeout(io_timeout, ws.flush()).await??,
                        _ => {}
                    }
                }
            }
            self.effects(&mut ws, &demand, &mut effects, &mut conn, streams)
                .await?;
        }
    }

    fn reply(
        request: Option<u64>,
        result: &SubscribeResult<'_>,
        conn: &mut Connection,
        streams: &mut Streams,
    ) -> anyhow::Result<Vec<Effect>> {
        let stream = Stream::from_wire(result.stream).context("unknown GRVT stream")?;
        let Some(request) = request else {
            return Ok(Vec::new());
        };
        let mut effects = Vec::new();
        for (selector, latest, snapshots) in result.anchors()? {
            let Some(key) = key_of(stream, selector) else {
                continue;
            };
            let Some(sub) = conn.subscriptions.get_mut(&key) else {
                continue;
            };
            if !sub.selector.acknowledged(request, latest, snapshots) {
                continue;
            }
            sub.progress = Instant::now();
            if snapshots > 0 {
                continue;
            }
            match streams.states.get_mut(&key) {
                Some(state) if stream == Stream::Trade => effects.extend(state.complete(key)),
                _ => effects.push(Effect::Resync(key, "reply declared no snapshot".to_owned())),
            }
        }
        Ok(effects)
    }

    fn frame(
        &self,
        text: &str,
        demand: &Demand,
        conn: &mut Connection,
        streams: &mut Streams,
        effects: &mut Vec<Effect>,
    ) -> anyhow::Result<()> {
        let received = get_atomic_clock_realtime().get_time_ns();
        if self.config.debug_frames {
            log::debug!("GRVT raw: {text}");
        }
        let (stream, selector, sequence, prev, feed) = match parse::frame(text)? {
            parse::Frame::Subscribed { request, result } => {
                effects.extend(Self::reply(request, &result, conn, streams)?);
                return Ok(());
            }
            parse::Frame::Other => return Ok(()),
            parse::Frame::Feed {
                stream,
                selector,
                sequence,
                prev,
                feed,
            } => (stream, selector, sequence, prev, feed),
        };
        let Some(key) = key_of(stream, selector) else {
            return Ok(());
        };
        let Some(sub) = conn.subscriptions.get_mut(&key) else {
            return Ok(());
        };
        let snapshot = match sub.selector.step(sequence, prev) {
            Step::Skip => {
                log::debug!("GRVT skipped {} {selector} {sequence}", stream.wire());
                return Ok(());
            }
            Step::Gap => {
                let reason = format!("sequence {sequence} with prev {prev} broke the chain");
                effects.push(Effect::Resync(key, reason));
                return Ok(());
            }
            Step::Snapshot { complete } => {
                sub.progress = Instant::now();
                Some(complete)
            }
            Step::Deliver => None,
        };
        let sequence = match snapshot {
            Some(_) => sub
                .selector
                .anchor()
                .context("GRVT snapshot before its reply")?,
            None => sequence,
        };
        let frame = Inbound {
            feed,
            snapshot,
            sequence,
            spec: self.spec(key.1)?,
            received,
        };
        self.deliver(key, &frame, demand, sub, streams, effects)
    }

    fn deliver(
        &self,
        key: Key,
        frame: &Inbound<'_>,
        demand: &Demand,
        sub: &mut Subscription,
        streams: &mut Streams,
        effects: &mut Vec<Effect>,
    ) -> anyhow::Result<()> {
        let (stream, _) = key;
        let Inbound {
            spec,
            sequence,
            snapshot,
            ..
        } = *frame;
        let state = streams
            .states
            .get_mut(&key)
            .context("GRVT subscription without state")?;
        let wants = |channel: Channel| demand.contains_key(&(channel, spec.id));
        let start = effects.len();
        let result = state.apply(frame, wants, &mut streams.published, effects);
        if let Ok(Some(event)) = &result
            && self.redundant(spec.id)
            && let Kind::Book(Some(book)) = &state.kind
        {
            let generation = *streams.active.get(&key).context("book without demand")?;
            let decision = streams
                .races
                .offer(&mut sub.cursor, generation, frame, book, *event)?;
            match decision {
                Decision::Publish => streams.wins = streams.wins.saturating_add(1),
                Decision::Duplicate => streams.duplicates = streams.duplicates.saturating_add(1),
                _ => {}
            }
            if decision != Decision::Publish {
                effects.truncate(start);
                if matches!(decision, Decision::Conflict | Decision::Resubscribe) {
                    if decision == Decision::Conflict {
                        self.config.quarantined.add();
                    }
                    effects.push(Effect::Resync(
                        key,
                        format!("redundant book {decision:?} at {sequence}"),
                    ));
                }
                return Ok(());
            }
        }
        if let Err(error) = result {
            if self.config.quarantined.add() {
                log::warn!(
                    "GRVT {} {} message quarantined: {error:#}",
                    stream.wire(),
                    spec.id
                );
            }
            if stream != Stream::Trade || snapshot.is_none() {
                effects.push(Effect::Resync(
                    key,
                    format!("{} frame rejected", stream.wire()),
                ));
                return Ok(());
            }
        }
        if snapshot == Some(true) {
            effects.extend(state.complete(key));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fixtures::{listing, synthetic as spec};
    use nautilus_model::{enums::BookAction, instruments::Instrument};
    use serde_json::Value;
    use tokio::{net::TcpListener, task::JoinHandle};
    use tokio_tungstenite::accept_async;

    const BTC: &str = "BTC_USDT_Perp";
    const ETH: &str = "ETH_USDT_Perp";

    #[test]
    fn revised_trade_definition_rejects_late_fill_and_reopens_recovery() -> anyhow::Result<()> {
        let id = spec(BTC)?.id;
        let key = (Stream::Trade, id);
        let mut streams = Streams::default();
        let old = streams.next_revision()?;
        let losses = nt_dex_support::quality::Quarantined::default();
        let mut state = State::new(Stream::Trade, old, &losses);
        let Kind::Trade(trades) = &mut state.kind else {
            anyhow::bail!("missing trade state")
        };
        trades.subscribed(100.into());
        assert!(trades.watermark.offer((1, 1), 101.into()));
        assert!(trades.watermark.offer((2, 1), 102.into()));
        let mut pending = trades.complete(key, old);
        let Some(Effect::Fill(_, _, hole)) = pending.pop() else {
            anyhow::bail!("missing initial fill")
        };
        streams.states.insert(key, state);
        streams.revised(id)?;
        let revised = streams.states.get_mut(&key).context("no revised state")?;
        assert_ne!(revised.generation, old);
        let Kind::Trade(trades) = &mut revised.kind else {
            anyhow::bail!("missing trade state")
        };
        trades.subscribed(103.into());
        assert!(trades.watermark.offer((3, 1), 104.into()));
        assert!(matches!(
            trades.complete(key, revised.generation).first(),
            Some(Effect::Fill(..))
        ));
        let previous_reply = Fill {
            key,
            generation: old,
            hole,
            rows: Err(anyhow::anyhow!("old reply")),
        };
        assert!(streams.filled(previous_reply).is_empty());
        assert_eq!(losses.count(), 0);
        let current = Fill {
            key,
            generation: streams.revision,
            hole,
            rows: Err(anyhow::anyhow!("current reply")),
        };
        assert!(streams.filled(current).is_empty());
        assert_eq!(losses.totals().gaps, 1);
        Ok(())
    }

    fn specs() -> anyhow::Result<Specs> {
        let specs = Specs::default();
        let (btc, eth) = (spec(BTC)?, spec(ETH)?);
        specs.write(|map| {
            map.insert(BTC.to_owned(), btc);
            map.insert(ETH.to_owned(), eth);
        })?;
        Ok(specs)
    }

    const NO_HTTP: &str = "http://127.0.0.1:9";

    fn feed(
        url_ws: String,
        url_http: &str,
        cancel: &CancellationToken,
    ) -> anyhow::Result<(Feed, mpsc::UnboundedReceiver<DataEvent>)> {
        let (tx, events) = mpsc::unbounded_channel();
        Ok((
            Feed {
                http: GrvtHttpClient::new(url_http, 2)?,
                config: GrvtDataClientConfig {
                    redundant_books: Vec::new(),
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
            Self::start_with(channels, NO_HTTP).await
        }

        async fn start_with(
            channels: &[(Channel, &str)],
            url_http: &str,
        ) -> anyhow::Result<(TcpListener, Self)> {
            Self::launch(channels, url_http, 1).await
        }

        async fn launch(
            channels: &[(Channel, &str)],
            url_http: &str,
            connections: usize,
        ) -> anyhow::Result<(TcpListener, Self)> {
            let listener = TcpListener::bind("127.0.0.1:0").await?;
            let cancel = CancellationToken::new();
            let (mut feed, events) = feed(
                format!("ws://{}", listener.local_addr()?),
                url_http,
                &cancel,
            )?;
            feed.config.connections = connections;
            if connections > 1 {
                feed.config.redundant_books = GrvtDataClientConfig::default().redundant_books;
                for &(_, symbol) in channels {
                    let tick = if symbol == "SOL_USDT_Perp" {
                        crate::fixtures::spec(symbol)?
                    } else {
                        spec(symbol)?
                    };
                    feed.instruments
                        .write(|map| map.insert(symbol.to_owned(), tick))?;
                }
            }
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
            let mut last = UnixNanos::default();
            for _ in 0..count {
                let Data::Trade(tick) = self.next().await? else {
                    anyhow::bail!("expected a trade")
                };
                assert!(
                    tick.ts_init >= last,
                    "trade {} would replay before its predecessor: {} < {last}",
                    tick.trade_id,
                    tick.ts_init
                );
                last = tick.ts_init;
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
        timed_book(symbol, sequence, prev, sequence, bids, asks)
    }

    fn timed_book(
        symbol: &str,
        sequence: u64,
        prev: u64,
        event: u64,
        bids: &[(&str, &str)],
        asks: &[(&str, &str)],
    ) -> Message {
        Message::text(
            json!({"stream":"v1.book.d","selector":format!("{symbol}@100"),
                "sequence_number":sequence.to_string(),"prev_sequence_number":prev.to_string(),
                "feed":{"event_time":T0.saturating_add(event).to_string(),"instrument":symbol,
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

    fn trade_frame(instrument: &str, sequence: u64, prev: u64, id: &str, time: u64) -> Message {
        Message::text(
            json!({"stream":"v1.trade","selector":format!("{BTC}@500"),
                "sequence_number":sequence.to_string(),"prev_sequence_number":prev.to_string(),
                "feed":trade_row(instrument, id, time)})
            .to_string(),
        )
    }

    fn trade(sequence: u64, prev: u64, id: &str) -> Message {
        trade_frame(BTC, sequence, prev, id, T0)
    }

    fn mini_snapshot() -> Message {
        Message::text(
            json!({"stream":"v1.mini.d","selector":format!("{BTC}@0"),"sequence_number":"0",
                "prev_sequence_number":"0","feed":{"event_time":"1795980218389400501",
                "instrument":BTC,"mark_price":"60383.531548031"}})
            .to_string(),
        )
    }

    async fn three_books() -> anyhow::Result<(Client, Server, Server, Server)> {
        let (listener, mut client) = Client::launch(&[(Channel::Depth, BTC)], NO_HTTP, 3).await?;
        let mut a = Server::accept(&listener).await?;
        let mut b = Server::accept(&listener).await?;
        let mut c = Server::accept(&listener).await?;
        for server in [&mut a, &mut b, &mut c] {
            let request = server.request().await?;
            assert_eq!(
                request.pointer("/params/use_global_sequence_number"),
                Some(&json!(true))
            );
            server.ack(&request, 10, 1).await?;
            server
                .send(book(0, 0, &[("100.0", "1.0")], &[("100.1", "1.0")]))
                .await?;
        }
        assert_eq!(client.book().await?, (spec(BTC)?.id, BookAction::Clear, 10));
        assert!(client.quiet().await);
        Ok((client, a, b, c))
    }

    #[tokio::test]
    async fn all_three_sockets_can_win_and_survive_primary_loss() -> anyhow::Result<()> {
        let (mut client, mut a, mut b, mut c) = three_books().await?;
        let first = book(12, 10, &[("100.0", "2.0")], &[]);
        a.send(first.clone()).await?;
        assert_eq!(
            client.book().await?,
            (spec(BTC)?.id, BookAction::Update, 12)
        );
        b.send(first.clone()).await?;
        c.send(first).await?;
        drop(a);
        let second = book(19, 12, &[("100.0", "3.0")], &[]);
        c.send(second.clone()).await?;
        assert_eq!(
            client.book().await?,
            (spec(BTC)?.id, BookAction::Update, 19)
        );
        b.send(second).await?;
        b.send(book(21, 19, &[], &[])).await?;
        b.send(book(25, 21, &[("100.0", "4.0")], &[])).await?;
        assert_eq!(
            client.book().await?,
            (spec(BTC)?.id, BookAction::Update, 25)
        );
        assert!(client.quiet().await);
        client.stop().await
    }

    #[tokio::test]
    async fn distinct_gateway_numbers_match_by_event_and_reject_sequence_rollback()
    -> anyhow::Result<()> {
        let (mut client, mut a, mut b, mut c) = three_books().await?;
        a.send(timed_book(BTC, 42, 10, 1, &[("100.0", "2.0")], &[]))
            .await?;
        assert_eq!(
            client.book().await?,
            (spec(BTC)?.id, BookAction::Update, 42)
        );
        b.send(timed_book(BTC, 25, 10, 1, &[("100.0", "2.0")], &[]))
            .await?;
        c.send(timed_book(BTC, 31, 10, 1, &[("100.0", "2.0")], &[]))
            .await?;
        b.send(timed_book(BTC, 41, 25, 2, &[("100.0", "3.0")], &[]))
            .await?;
        assert!(client.quiet().await);
        c.send(timed_book(BTC, 49, 31, 2, &[("100.0", "3.0")], &[]))
            .await?;
        assert_eq!(
            client.book().await?,
            (spec(BTC)?.id, BookAction::Update, 49)
        );
        assert!(client.quiet().await);
        client.stop().await
    }

    #[tokio::test]
    async fn crossing_gap_and_conflicting_copy_do_not_poison_other_lanes() -> anyhow::Result<()> {
        let (mut client, mut a, mut b, mut c) = three_books().await?;
        a.send(book(11, 10, &[("100.2", "1.0")], &[])).await?;
        let retry = a.request().await?;
        b.send(book(13, 12, &[], &[])).await?;
        b.request().await?;
        c.send(book(11, 10, &[("100.0", "2.0")], &[])).await?;
        assert_eq!(
            client.book().await?,
            (spec(BTC)?.id, BookAction::Update, 11)
        );
        a.ack(&retry, 11, 1).await?;
        a.send(timed_book(
            BTC,
            0,
            0,
            11,
            &[("100.0", "9.0")],
            &[("100.1", "1.0")],
        ))
        .await?;
        a.request().await?;
        c.send(book(12, 11, &[("100.0", "3.0")], &[])).await?;
        assert_eq!(
            client.book().await?,
            (spec(BTC)?.id, BookAction::Update, 12)
        );
        client.stop().await
    }

    #[tokio::test]
    async fn captured_sol_on_three_sockets_replays_once() -> anyhow::Result<()> {
        let symbol = "SOL_USDT_Perp";
        let (listener, mut client) =
            Client::launch(&[(Channel::Depth, symbol)], NO_HTTP, 3).await?;
        let mut servers = [
            Server::accept(&listener).await?,
            Server::accept(&listener).await?,
            Server::accept(&listener).await?,
        ];
        for server in &mut servers {
            let request = server.request().await?;
            assert_eq!(request.get("id"), Some(&json!(1)));
        }
        let rows = crate::fixtures::rows(include_str!("../test_data/startup-book-SOL.jsonl"))?;
        let mut replay = OrderBook::new(spec(symbol)?.id, BookType::L2_MBP);
        let mut seen = 0_usize;
        for (_, raw) in rows {
            for server in &mut servers {
                server.send(Message::text(raw.clone())).await?;
            }
            if let parse::Frame::Feed { sequence, .. } = parse::frame(&raw)? {
                let Data::BookDeltas(batch) = client.next().await? else {
                    anyhow::bail!("expected book");
                };
                assert_eq!(
                    batch.sequence,
                    if sequence == 0 {
                        10_658_122_744_900_000
                    } else {
                        sequence
                    }
                );
                replay.apply_deltas(&batch)?;
                anyhow::ensure!(
                    replay.best_bid_price().context("missing bid")?
                        < replay.best_ask_price().context("missing ask")?,
                    "crossed SOL"
                );
                seen = seen.saturating_add(1);
            }
        }
        assert_eq!(seen, 41);
        assert!(client.quiet().await);
        client.stop().await
    }

    #[tokio::test]
    async fn connection_count_controls_real_sockets() -> anyhow::Result<()> {
        for connections in [0, 9] {
            assert!(
                GrvtDataClientConfig {
                    connections,
                    ..Default::default()
                }
                .validate()
                .is_err()
            );
        }
        for connections in [1, 2, 4] {
            let (listener, client) =
                Client::launch(&[(Channel::Depth, BTC)], NO_HTTP, connections).await?;
            let mut peers = Vec::new();
            for _ in 0..connections {
                let mut peer = Server::accept(&listener).await?;
                peer.request().await?;
                peers.push(peer);
            }
            assert!(
                timeout(Duration::from_millis(100), listener.accept())
                    .await
                    .is_err()
            );
            client.stop().await?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn replicas_only_request_selected_depth() -> anyhow::Result<()> {
        let channels = [
            (Channel::Depth, BTC),
            (Channel::Depth, ETH),
            (Channel::Depth, "SOL_USDT_Perp"),
            (Channel::Depth, "XRP_USDT_Perp"),
            (Channel::Trades, BTC),
        ];
        let (listener, client) = Client::launch(&channels, NO_HTTP, 3).await?;
        let mut primary = Server::accept(&listener).await?;
        let mut second = Server::accept(&listener).await?;
        let mut third = Server::accept(&listener).await?;
        let request = primary.request().await?;
        assert_eq!(
            request
                .pointer("/params/selectors")
                .and_then(Value::as_array)
                .map(Vec::len),
            Some(4)
        );
        assert_eq!(
            primary.request().await?.pointer("/params/stream"),
            Some(&json!(Stream::Trade.wire()))
        );
        for server in [&mut second, &mut third] {
            let request = server.request().await?;
            assert_eq!(
                request.pointer("/params/selectors"),
                Some(&json!([
                    "BTC_USDT_Perp@100",
                    "ETH_USDT_Perp@100",
                    "SOL_USDT_Perp@100"
                ]))
            );
            assert!(
                timeout(Duration::from_millis(100), server.request())
                    .await
                    .is_err()
            );
        }
        client.stop().await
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
    async fn missing_book_retry_reply_stays_on_the_same_socket() -> anyhow::Result<()> {
        let (listener, mut client) = Client::start(&[(Channel::Depth, BTC)]).await?;
        let mut server = Server::accept(&listener).await?;
        let first = server.request().await?;
        server.ack(&first, 10, 0).await?;
        let missed = server.request().await?;
        let retry = server.request().await?;
        assert_ne!(missed.get("id"), retry.get("id"));
        server.ack(&missed, 15, 1).await?;
        server
            .send(book(0, 0, &[("90.0", "1.0")], &[("90.1", "1.0")]))
            .await?;
        server.ack(&retry, 20, 1).await?;
        server
            .send(book(0, 0, &[("100.0", "1.0")], &[("100.1", "1.0")]))
            .await?;
        assert_eq!(client.book().await?, (spec(BTC)?.id, BookAction::Clear, 20));
        client.stop().await
    }

    #[test]
    fn retiring_a_book_cancels_its_retry() -> anyhow::Result<()> {
        let key = (Stream::Book, spec(BTC)?.id);
        let mut conn = Connection::default();
        let now = Instant::now();
        let due = now
            .checked_add(Duration::from_secs(1))
            .context("deadline")?;
        conn.retry_at.insert(key, due);
        conn.resyncs.insert(key, vec![now]);
        assert_eq!(conn.due_books(now), []);
        conn.retire(&key);
        assert_eq!(conn.due_books(due), []);
        assert!(conn.resyncs.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn stale_book_retries_leave_other_books_live() -> anyhow::Result<()> {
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
        server.send(book(13, 12, &[], &[])).await?;
        for anchor in [0, 9, 0] {
            let retry = server.request().await?;
            assert_eq!(
                retry.pointer("/params/selectors"),
                Some(&json!(["BTC_USDT_Perp@100"]))
            );
            server.ack(&retry, anchor, 1).await?;
            server
                .send(book(0, 0, &[("90.0", "1.0")], &[("90.1", "1.0")]))
                .await?;
        }
        server.send(book(11, 0, &[("90.0", "2.0")], &[])).await?;
        server
            .send(book_for(ETH, 11, 10, &[("10.0", "2.0")], &[]))
            .await?;
        assert_eq!(
            client.book().await?,
            (spec(ETH)?.id, BookAction::Update, 11)
        );
        assert!(
            timeout(Duration::from_millis(200), server.request())
                .await
                .is_err()
        );
        let retry = server.request().await?;
        assert_eq!(
            retry.pointer("/params/selectors"),
            Some(&json!(["BTC_USDT_Perp@100"]))
        );
        server.ack(&retry, 20, 1).await?;
        server
            .send(book(0, 0, &[("100.0", "1.0")], &[("100.1", "1.0")]))
            .await?;
        assert_eq!(client.book().await?, (spec(BTC)?.id, BookAction::Clear, 20));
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
        server.send(trade_frame(BTC, 0, 0, "10-1", T0)).await?;
        server.0.close(None).await?;
        let mut server = Server::accept(&listener).await?;
        let request = server.request().await?;
        server.ack(&request, 30, 2).await?;
        server.send(trade_frame(BTC, 0, 0, "20-1", T0 + 10)).await?;
        server.send(trade_frame(BTC, 0, 0, "21-1", T0 + 11)).await?;
        server
            .send(trade_frame(BTC, 31, 30, "22-1", T0 + 12))
            .await?;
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
        server.send(trade_frame(ETH, 2, 1, "9-1", T0)).await?;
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

    #[derive(Clone, Copy, Debug)]
    enum Peer {
        NoPong,
        NoReply,
        NoMiniSnapshot,
        StalledTradeSnapshot,
        SlowTradeSnapshot,
    }

    async fn served(peer: Peer, channel: Channel) -> anyhow::Result<Option<anyhow::Error>> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let cancel = CancellationToken::new();
        let (feed, _events) = feed(format!("ws://{}", listener.local_addr()?), NO_HTTP, &cancel)?;
        let server = tokio::spawn(async move {
            let mut server = Server::accept(&listener).await?;
            let request = server.request().await?;
            match peer {
                Peer::NoReply => {}
                Peer::NoMiniSnapshot => server.ack(&request, 1, 1).await?,
                Peer::StalledTradeSnapshot => {
                    server.ack(&request, 1, 500).await?;
                    server.send(trade(0, 0, "1-1")).await?;
                }
                Peer::SlowTradeSnapshot => {
                    server.ack(&request, 1, 500).await?;
                    for n in 1..=8 {
                        server.send(trade(0, 0, &format!("{n}-1"))).await?;
                        server.idle(Duration::from_secs(1)).await;
                    }
                }
                Peer::NoPong => {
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
            feed.serve(socket, &mut rx, &mut refreshed, &mut Streams::default()),
        )
        .await;
        server.abort();
        Ok(result.ok().and_then(Result::err))
    }

    #[tokio::test]
    async fn missing_pong_reply_or_snapshot_fail_the_socket() -> anyhow::Result<()> {
        for (peer, expected) in [
            (Peer::NoPong, "heartbeat"),
            (Peer::NoReply, "acknowledgement"),
            (Peer::NoMiniSnapshot, "snapshot"),
        ] {
            let error = served(peer, Channel::Quotes)
                .await?
                .with_context(|| format!("{peer:?}: unhealthy socket stayed up"))?;
            assert!(error.to_string().contains(expected), "{peer:?}: {error}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn slow_trade_snapshot_keeps_the_socket_while_it_progresses() -> anyhow::Result<()> {
        let error = served(Peer::SlowTradeSnapshot, Channel::Trades).await?;
        assert!(error.is_none(), "{error:?}");
        Ok(())
    }

    #[tokio::test]
    async fn stalled_trade_snapshot_fails_the_socket() -> anyhow::Result<()> {
        let error = served(Peer::StalledTradeSnapshot, Channel::Trades)
            .await?
            .context("a stalled trade snapshot kept the socket")?;
        assert!(error.to_string().contains("snapshot"), "{error}");
        Ok(())
    }
}
