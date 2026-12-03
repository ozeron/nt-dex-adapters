//! Public `RISEx` WebSocket session.
//!
//! A connection holds one subscription per channel, filtered by numeric market IDs. A new
//! `subscribe` replaces the filter, except on `orderbook`, where it adds markets and sends
//! snapshots only for the new ones. Dropping one book market therefore means unsubscribing the
//! whole channel and subscribing the rest again. Every acknowledgement must echo the requested
//! market IDs: the venue silently drops filters it cannot parse and then streams all markets.
//! Requests on one channel are acknowledged in order, so acknowledgements match the oldest
//! outstanding request.
//! `system` takes no filter; its snapshot and updates become `InstrumentStatus` per market. The
//! session keeps the latest status of every market, and a market that gains status subscribers
//! receives it at once, since the venue does not resend a snapshot for an unchanged filter.
//!
//! Quotes and book deltas share the `orderbook` filter. When a market gains book or quote
//! subscribers while its book is already mirrored, the verified mirror publishes a snapshot or
//! the current quote, since the venue sends nothing new for a filter that did not change.
//!
//! A book snapshot can arrive before its acknowledgement. Updates for a market without a
//! snapshot are ignored, as are frames for markets that are no longer listed. A checksum
//! mismatch, malformed level or off-grid book value resyncs the channel with fresh snapshots,
//! and so does a changed market definition. A market with no snapshot within the I/O timeout, a
//! missing acknowledgement, a rejected subscription or a missing Pong reconnects the socket and
//! restores all subscriptions. As in `NautilusTrader`'s own clients, trades printed while no socket
//! was reading are not read back; `replay-risex` reconciliation reports them.
//!
//! Everything leaves through `Output`, which drops repeats across reconnects; see `output`.
//!
//! A trade, oracle or funding payload that does not fit its instrument is logged with its raw
//! frame and dropped; the socket stays up. `debug_frames` logs every raw frame at debug level.

mod output;

use std::{
    collections::{BTreeMap, BTreeSet, HashMap, VecDeque},
    time::Duration,
};

use anyhow::Context;
use futures_util::{SinkExt, StreamExt};
use nautilus_common::{live::sender::EventSender, messages::DataEvent};
use nautilus_core::{UnixNanos, time::get_atomic_clock_realtime};
use nautilus_model::{data::Data, identifiers::InstrumentId};
use serde::Deserialize;
use serde_json::json;
use tokio::{
    net::TcpStream,
    sync::watch,
    time::{Instant, MissedTickBehavior, interval, sleep, timeout},
};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async, tungstenite::Message};
use tokio_util::sync::CancellationToken;

use crate::{
    config::RisexDataClientConfig,
    listings::{MarketMap, Markets},
    parse::{self, Channel, Digest, Envelope, MarketSpec, Mirror, VenueTrade, Wire},
};
use output::Output;

pub(crate) type Demand = BTreeSet<(Channel, InstrumentId)>;
type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;
type Filters = BTreeMap<Wire, BTreeSet<u32>>;

const UNFILTERED: u32 = 0;

pub(crate) struct Stream {
    pub config: RisexDataClientConfig,
    pub markets: watch::Receiver<Markets>,
    pub sender: EventSender<DataEvent>,
    pub cancel: CancellationToken,
}

#[derive(Debug)]
pub(crate) struct Emit {
    data: Data,
    block: Option<u64>,
    digest: Option<Digest>,
}

impl Emit {
    const fn new(data: Data, block: Option<u64>) -> Self {
        Self {
            data,
            block,
            digest: None,
        }
    }

    fn trade(trade: &VenueTrade) -> Self {
        Self {
            data: Data::Trade(trade.tick),
            block: Some(trade.block),
            digest: Some(trade.digest()),
        }
    }
}

#[derive(Deserialize)]
struct Echo {
    #[serde(default)]
    market_ids: Vec<u32>,
}

#[derive(Default)]
struct Session {
    subscribed: Filters,
    pending: HashMap<Wire, VecDeque<(BTreeSet<u32>, Instant)>>,
    books: HashMap<u32, Mirror>,
    awaiting: HashMap<u32, Instant>,
    statuses: HashMap<InstrumentId, nautilus_model::data::InstrumentStatus>,
    resync: bool,
}

impl Session {
    fn requests(&mut self, wanted: &Filters) -> Vec<String> {
        let mut out = Vec::new();
        let now = Instant::now();
        for wire in Wire::ALL {
            let want = wanted.get(&wire).cloned().unwrap_or_default();
            let have = self.subscribed.get(&wire).cloned().unwrap_or_default();
            let resync = wire == Wire::Orderbook && std::mem::take(&mut self.resync);
            if want == have && !resync {
                continue;
            }
            let unsubscribe = json!({"method":"unsubscribe","params":{"channel":wire.name()}});
            let request = if want.is_empty() {
                out.push(unsubscribe.to_string());
                None
            } else if wire == Wire::Orderbook && !resync && have.is_subset(&want) {
                Some(want.difference(&have).copied().collect::<BTreeSet<_>>())
            } else {
                if wire == Wire::Orderbook && !have.is_empty() {
                    out.push(unsubscribe.to_string());
                    self.books.clear();
                    self.awaiting.clear();
                }
                Some(want.clone())
            };
            if let Some(ids) = request {
                if wire.filtered() {
                    out.push(
                        json!({"method":"subscribe","params":{"channel":wire.name(),"market_ids":ids}})
                            .to_string(),
                    );
                } else {
                    out.push(
                        json!({"method":"subscribe","params":{"channel":wire.name()}}).to_string(),
                    );
                }
                if wire == Wire::Orderbook {
                    for id in &ids {
                        self.awaiting.insert(*id, now);
                    }
                }
                let echo = if wire.filtered() {
                    ids
                } else {
                    BTreeSet::new()
                };
                self.pending.entry(wire).or_default().push_back((echo, now));
            }
            if wire == Wire::Orderbook {
                self.books.retain(|id, _| want.contains(id));
                self.awaiting.retain(|id, _| want.contains(id));
            }
            if want.is_empty() {
                self.subscribed.remove(&wire);
                self.pending.remove(&wire);
            } else {
                self.subscribed.insert(wire, want);
            }
        }
        out
    }

    fn acknowledged(&mut self, frame: &Envelope<'_>, text: &str) -> anyhow::Result<()> {
        anyhow::ensure!(
            frame.status == Some("success"),
            "RISEx rejected a request: {text}"
        );
        if frame.kind != Some("subscribed") {
            return Ok(());
        }
        let wire = frame
            .channel
            .and_then(Wire::from_name)
            .with_context(|| format!("RISEx acknowledged an unknown channel: {text}"))?;
        let echo: Echo = frame
            .data
            .map(|data| serde_json::from_str(data.get()))
            .transpose()?
            .unwrap_or(Echo {
                market_ids: Vec::new(),
            });
        let echoed: BTreeSet<u32> = echo.market_ids.into_iter().collect();
        if let Some(queue) = self.pending.get_mut(&wire)
            && let Some((requested, _)) = queue.pop_front()
        {
            if queue.is_empty() {
                self.pending.remove(&wire);
            }
            anyhow::ensure!(
                requested == echoed,
                "RISEx {} filter differs from the request: {text}",
                wire.name()
            );
        }
        Ok(())
    }

    fn check(&self, limit: Duration) -> anyhow::Result<()> {
        for (wire, (_, since)) in self
            .pending
            .iter()
            .filter_map(|(wire, queue)| Some((wire, queue.front()?)))
        {
            anyhow::ensure!(
                since.elapsed() < limit,
                "RISEx {} acknowledgement timeout",
                wire.name()
            );
        }
        for (market, since) in &self.awaiting {
            anyhow::ensure!(
                since.elapsed() < limit,
                "RISEx book snapshot timeout for market {market}"
            );
        }
        Ok(())
    }
}

impl Stream {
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
    ) -> anyhow::Result<impl Future<Output = ()> + Send> {
        let first = self.open().await?;
        Ok(async move {
            let mut socket = Some(first);
            let mut backoff = 1u64;
            let mut output = Output::default();
            loop {
                let started = Instant::now();
                let run = async {
                    let connection = match socket.take() {
                        Some(s) => s,
                        None => self.open().await?,
                    };
                    Box::pin(self.serve(connection, &mut rx, &mut output)).await
                };
                tokio::select! {
                    () = self.cancel.cancelled() => break,
                    result = run => match result {
                        Ok(()) => break,
                        Err(error) => log::warn!("RISEx public feed interrupted: {error:#}"),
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

    fn filters(demand: &Demand, markets: &MarketMap) -> Filters {
        let by_id = markets.ids();
        let mut out = Filters::new();
        for (channel, id) in demand {
            let wire = channel.wire();
            if !wire.filtered() {
                out.entry(wire).or_default().insert(UNFILTERED);
            } else if let Some(spec) = by_id.get(id) {
                out.entry(wire).or_default().insert(spec.market_id);
            }
        }
        out
    }

    async fn serve(
        &self,
        mut ws: Socket,
        rx: &mut watch::Receiver<Demand>,
        output: &mut Output,
    ) -> anyhow::Result<()> {
        let io_timeout = Duration::from_secs(self.config.io_timeout_secs);
        let pong_timeout = Duration::from_secs(self.config.pong_timeout_secs);
        let mut markets_rx = self.markets.clone();
        let mut markets_open = true;
        let mut session = Session::default();
        let mut health = interval(Duration::from_secs(1));
        let mut ping = interval(Duration::from_secs(self.config.heartbeat_secs));
        ping.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let deadline = sleep(pong_timeout);
        tokio::pin!(deadline);
        let mut awaiting_pong = false;
        let mut ping_id = 0_u64;
        let mut served = Demand::new();
        loop {
            let demand = rx.borrow_and_update().clone();
            let markets = markets_rx.borrow_and_update().clone();
            let filters = Self::filters(&demand, &markets);
            for request in session.requests(&filters) {
                timeout(io_timeout, ws.send(Message::text(request))).await??;
            }
            Self::joined(&demand, &served, &markets, &session, output, &self.sender)?;
            served.clone_from(&demand);
            loop {
                tokio::select! {
                    change = rx.changed() => {
                        if change.is_err() {
                            return Ok(());
                        }
                        break;
                    }
                    change = markets_rx.changed(), if markets_open => {
                        if change.is_err() {
                            markets_open = false;
                            continue;
                        }
                        session.resync = session.subscribed.contains_key(&Wire::Orderbook);
                        break;
                    }
                    _ = health.tick() => session.check(io_timeout)?,
                    () = &mut deadline, if awaiting_pong => anyhow::bail!("RISEx heartbeat timeout"),
                    _ = ping.tick(), if !awaiting_pong => {
                        ping_id = ping_id.wrapping_add(1);
                        timeout(io_timeout, ws.send(Message::Ping(ping_id.to_be_bytes().to_vec().into()))).await??;
                        deadline.as_mut().reset(Instant::now().checked_add(pong_timeout).context("invalid Pong deadline")?);
                        awaiting_pong = true;
                    }
                    incoming = ws.next() => {
                        match incoming.context("RISEx stream closed")?? {
                            Message::Text(text) => {
                                if self.text(&text, &demand, &markets, &mut session, output)? {
                                    break;
                                }
                            }
                            Message::Pong(payload) if payload.as_ref() == ping_id.to_be_bytes() => awaiting_pong = false,
                            Message::Close(_) => anyhow::bail!("RISEx closed connection"),
                            Message::Ping(_) => timeout(io_timeout, ws.flush()).await??,
                            _ => {}
                        }
                    }
                }
            }
        }
    }

    fn text(
        &self,
        text: &str,
        demand: &Demand,
        markets: &MarketMap,
        session: &mut Session,
        output: &mut Output,
    ) -> anyhow::Result<bool> {
        for emit in self.frame(text, demand, markets, session)? {
            output.publish(&self.sender, emit)?;
        }
        Ok(session.resync)
    }

    fn joined(
        demand: &Demand,
        served: &Demand,
        markets: &MarketMap,
        session: &Session,
        output: &mut Output,
        sender: &EventSender<DataEvent>,
    ) -> anyhow::Result<()> {
        let by_id = markets.ids();
        let received = get_atomic_clock_realtime().get_time_ns();
        for (channel, id) in demand.difference(served) {
            if *channel == Channel::Status {
                output.forget_status(*id);
                if let Some(status) = session.statuses.get(id) {
                    output.publish(sender, Emit::new(Data::InstrumentStatus(*status), None))?;
                }
                continue;
            }
            let Some(spec) = by_id.get(id).copied() else {
                continue;
            };
            let Some(mirror) = session.books.get(&spec.market_id) else {
                continue;
            };
            let data = match channel {
                Channel::Book => Data::BookDeltas(Box::new(mirror.snapshot(spec, received)?)),
                Channel::Quotes => {
                    output.forget_quote(spec.id);
                    let Some(quote) = mirror.current_quote(spec, received)? else {
                        continue;
                    };
                    Data::Quote(quote)
                }
                _ => continue,
            };
            output.publish(sender, Emit::new(data, None))?;
        }
        Ok(())
    }

    fn frame(
        &self,
        text: &str,
        demand: &Demand,
        markets: &MarketMap,
        session: &mut Session,
    ) -> anyhow::Result<Vec<Emit>> {
        let received = get_atomic_clock_realtime().get_time_ns();
        if self.config.debug_frames {
            log::debug!("RISEx raw: {text}");
        }
        let frame: Envelope = serde_json::from_str(text)?;
        if matches!(frame.kind, Some("subscribed" | "unsubscribed")) {
            session.acknowledged(&frame, text)?;
            return Ok(Vec::new());
        }
        if frame.status == Some("error") {
            anyhow::bail!("RISEx request failed: {text}");
        }
        let Some(wire) = frame.channel.and_then(Wire::from_name) else {
            return Ok(Vec::new());
        };
        let block = frame.block_number;
        let emit = |data| Emit::new(data, block);
        let wanted = |channel, id| demand.contains(&(channel, id));
        let mut out = Vec::new();
        match wire {
            Wire::Orderbook => {
                if let Some(spec) = listed(markets, &frame)? {
                    self.book(spec, &frame, demand, session, received, text, &mut out);
                }
            }
            Wire::Trades => {
                if let Some(spec) = listed(markets, &frame)?
                    && wanted(Channel::Trades, spec.id)
                {
                    match parse::trade(spec, &frame, received) {
                        Ok(trade) => out.push(Emit::trade(&trade)),
                        Err(error) => quarantine(wire, &error, text),
                    }
                }
            }
            Wire::Oracle => match parse::oracle(&markets.by_market, &frame, received) {
                Ok(prices) => {
                    for data in prices {
                        let channel = if matches!(data, Data::MarkPrice(_)) {
                            Channel::Mark
                        } else {
                            Channel::Index
                        };
                        if wanted(channel, data.instrument_id()) {
                            out.push(emit(data));
                        }
                    }
                }
                Err(error) => quarantine(wire, &error, text),
            },
            Wire::Funding => match parse::funding(&markets.by_market, &frame, received) {
                Ok(rates) => {
                    for rate in rates {
                        if wanted(Channel::Funding, rate.instrument_id) {
                            out.push(emit(Data::FundingRate(rate)));
                        }
                    }
                }
                Err(error) => quarantine(wire, &error, text),
            },
            Wire::System => match parse::system(&markets.by_market, &frame, received) {
                Ok(statuses) => {
                    for status in statuses {
                        session.statuses.insert(status.instrument_id, status);
                        if wanted(Channel::Status, status.instrument_id) {
                            out.push(emit(Data::InstrumentStatus(status)));
                        }
                    }
                }
                Err(error) => quarantine(wire, &error, text),
            },
        }
        Ok(out)
    }

    #[expect(clippy::too_many_arguments, reason = "one frame's routing context")]
    fn book(
        &self,
        spec: MarketSpec,
        frame: &Envelope<'_>,
        demand: &Demand,
        session: &mut Session,
        received: UnixNanos,
        text: &str,
        out: &mut Vec<Emit>,
    ) {
        let subscribed = session
            .subscribed
            .get(&Wire::Orderbook)
            .is_some_and(|ids| ids.contains(&spec.market_id));
        if !subscribed {
            return;
        }
        if frame.kind == Some("snapshot") {
            session.awaiting.remove(&spec.market_id);
            session.books.insert(spec.market_id, Mirror::default());
        }
        let Some(mirror) = session.books.get_mut(&spec.market_id) else {
            return;
        };
        match mirror.apply(spec, frame, received) {
            Ok(update) => {
                if let Some(deltas) = update.deltas
                    && demand.contains(&(Channel::Book, spec.id))
                {
                    out.push(Emit::new(Data::BookDeltas(Box::new(deltas)), None));
                }
                if let Some(quote) = update.quote
                    && demand.contains(&(Channel::Quotes, spec.id))
                {
                    out.push(Emit::new(Data::Quote(quote), None));
                }
            }
            Err(error) => {
                log::warn!("RISEx book for {} resyncing: {error:#}", spec.id);
                if self.config.debug_frames {
                    log::debug!("RISEx frame that broke the book: {text}");
                }
                session.resync = true;
            }
        }
    }
}

fn listed(markets: &MarketMap, frame: &Envelope<'_>) -> anyhow::Result<Option<MarketSpec>> {
    Ok(markets.by_market.get(&frame.market()?).copied())
}

fn quarantine(wire: Wire, error: &anyhow::Error, text: &str) {
    log::warn!(
        "RISEx {} message quarantined: {error:#}; raw={text}",
        wire.name()
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use nautilus_model::enums::{
        BookAction::{Add, Clear},
        MarketStatusAction::{Pause, Trading},
    };
    use tokio::{net::TcpListener, sync::mpsc};
    use tokio_tungstenite::accept_async;

    fn spec() -> anyhow::Result<MarketSpec> {
        Ok(MarketSpec {
            id: crate::instrument_id("BTC")?,
            market_id: 1,
            tick: "0.1".parse().map_err(anyhow::Error::msg)?,
            lot: "0.001".parse().map_err(anyhow::Error::msg)?,
            funding_minutes: Some(60),
            min_quantity: "0.001".parse().map_err(anyhow::Error::msg)?,
        })
    }

    fn markets() -> anyhow::Result<watch::Receiver<Markets>> {
        let map = MarketMap {
            by_market: HashMap::from([(1, spec()?)]),
        };
        Ok(watch::channel(std::sync::Arc::new(map)).1)
    }

    fn snapshot(block: u64) -> String {
        json!({"method":"snapshot","channel":"orderbook","type":"snapshot","market_id":"1",
            "data":{"market_id":1,"bids":[{"price":"100","quantity":"1","order_count":1}],
            "asks":[{"price":"101","quantity":"2","order_count":1}]},
            "level_count":2,"block_number":block,"log_index":0,"worker_timestamp":"1"})
        .to_string()
    }

    fn update(block: u64, checksum: u32) -> String {
        json!({"channel":"orderbook","type":"update","market_id":"1",
            "data":{"market_id":1,"bids":[{"price":"100.5","quantity":"3","order_count":1}],"asks":[]},
            "checksum":checksum,"block_number":block,"log_index":1,"worker_timestamp":"2"})
        .to_string()
    }

    fn ack(channel: &str, ids: &[u32]) -> String {
        json!({"type":"subscribed","method":"subscribe","status":"success","channel":channel,
            "data":{"market_ids":ids}})
        .to_string()
    }

    fn good_checksum() -> anyhow::Result<u32> {
        let mut mirror = Mirror::default();
        let spec = spec()?;
        for text in [snapshot(10), update(11, 0)] {
            let frame: Envelope = serde_json::from_str(&text)?;
            let _ = mirror.apply(spec, &frame, UnixNanos::default());
        }
        mirror.checksum()
    }

    async fn next_text(ws: &mut WebSocketStream<TcpStream>) -> anyhow::Result<serde_json::Value> {
        loop {
            let message = ws.next().await.context("client went away")??;
            if let Message::Text(text) = message {
                return Ok(serde_json::from_str(&text)?);
            }
        }
    }

    fn stream(
        url_ws: String,
        sender: EventSender<DataEvent>,
        cancel: CancellationToken,
    ) -> anyhow::Result<Stream> {
        Ok(Stream {
            config: RisexDataClientConfig {
                url_ws,
                io_timeout_secs: 2,
                ..Default::default()
            },
            markets: markets()?,
            sender,
            cancel,
        })
    }

    #[tokio::test]
    async fn checksum_mismatch_resubscribes_and_restarts_book() -> anyhow::Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let url_ws = format!("ws://{}", listener.local_addr()?);
        let good = good_checksum()?;
        let server = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await?;
            let mut ws = accept_async(tcp).await?;
            let first = next_text(&mut ws).await?;
            assert_eq!(
                first,
                json!({"method":"subscribe","params":{"channel":"orderbook","market_ids":[1]}})
            );
            ws.send(Message::text(snapshot(10))).await?;
            ws.send(Message::text(ack("orderbook", &[1]))).await?;
            ws.send(Message::text(update(11, good))).await?;
            ws.send(Message::text(update(12, good.wrapping_add(1))))
                .await?;
            assert_eq!(
                next_text(&mut ws).await?,
                json!({"method":"unsubscribe","params":{"channel":"orderbook"}})
            );
            assert_eq!(next_text(&mut ws).await?, first);
            ws.send(Message::text(update(12, good))).await?;
            ws.send(Message::text(snapshot(13))).await?;
            ws.send(Message::text(ack("orderbook", &[1]))).await?;
            ws.send(Message::text(update(14, good))).await?;
            while let Some(Ok(message)) = ws.next().await {
                if message.is_close() {
                    break;
                }
            }
            anyhow::Ok(())
        });
        let (tx, mut events) = mpsc::unbounded_channel();
        let cancel = CancellationToken::new();
        let stream = stream(url_ws, EventSender::from(tx), cancel.clone())?;
        let id = spec()?.id;
        let (_demand, rx) = watch::channel(Demand::from([(Channel::Book, id)]));
        let task = tokio::spawn(stream.connect_and_run(rx).await?);
        let mut sequences = Vec::new();
        while sequences.len() < 4 {
            let event = timeout(Duration::from_secs(5), events.recv())
                .await?
                .context("feed ended")?;
            let DataEvent::Data(Data::BookDeltas(book)) = event else {
                anyhow::bail!("unexpected event");
            };
            let first = book.deltas.first().context("empty batch")?;
            sequences.push((first.action, book.sequence >> 20));
        }
        assert_eq!(
            sequences,
            vec![(Clear, 10), (Add, 11), (Clear, 13), (Add, 14)]
        );
        cancel.cancel();
        task.await?;
        server.await??;
        Ok(())
    }

    #[tokio::test]
    async fn dropped_filter_reconnects() -> anyhow::Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let url_ws = format!("ws://{}", listener.local_addr()?);
        let server = tokio::spawn(async move {
            for echoed in [&[][..], &[1][..]] {
                let (tcp, _) = listener.accept().await?;
                let mut ws = accept_async(tcp).await?;
                let request = next_text(&mut ws).await?;
                assert_eq!(request.pointer("/params/channel"), Some(&json!("trades")));
                ws.send(Message::text(ack("trades", echoed))).await?;
                if !echoed.is_empty() {
                    let trade = json!({"channel":"trades","type":"update","market_id":"1",
                        "data":{"id":"0xa-0xb","maker_side":1,"price":"100.1","size":"0.002"},
                        "block_number":5,"log_index":7,"worker_timestamp":"9"});
                    ws.send(Message::text(trade.to_string())).await?;
                    while let Some(Ok(message)) = ws.next().await {
                        if message.is_close() {
                            break;
                        }
                    }
                }
            }
            anyhow::Ok(())
        });
        let (tx, mut events) = mpsc::unbounded_channel();
        let cancel = CancellationToken::new();
        let stream = stream(url_ws, EventSender::from(tx), cancel.clone())?;
        let (_demand, rx) = watch::channel(Demand::from([(Channel::Trades, spec()?.id)]));
        let task = tokio::spawn(stream.connect_and_run(rx).await?);
        let Some(DataEvent::Data(Data::Trade(trade))) =
            timeout(Duration::from_secs(8), events.recv()).await?
        else {
            anyhow::bail!("missing trade after reconnect");
        };
        assert_eq!(
            trade.aggressor_side,
            nautilus_model::enums::AggressorSide::Buy
        );
        assert!(trade.trade_id.as_str().starts_with("5-7-"));
        cancel.cancel();
        task.await?;
        server.await??;
        Ok(())
    }

    #[tokio::test]
    async fn missing_pong_reconnects() -> anyhow::Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let url_ws = format!("ws://{}", listener.local_addr()?);
        let server = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await?;
            let _ws = accept_async(tcp).await?;
            sleep(Duration::from_secs(30)).await;
            anyhow::Ok(())
        });
        let (tx, _events) = mpsc::unbounded_channel();
        let mut stream = stream(url_ws, EventSender::from(tx), CancellationToken::new())?;
        stream.config.heartbeat_secs = 1;
        stream.config.pong_timeout_secs = 1;
        let (_demand, mut rx) = watch::channel(Demand::new());
        let error = timeout(
            Duration::from_secs(5),
            Box::pin(stream.serve(stream.open().await?, &mut rx, &mut Output::default())),
        )
        .await?
        .err()
        .context("silent peer stayed connected")?;
        assert!(error.to_string().contains("heartbeat"), "{error}");
        server.abort();
        Ok(())
    }

    #[test]
    fn removing_a_book_market_resubscribes_the_rest() {
        let mut session = Session::default();
        let both = Filters::from([(Wire::Orderbook, BTreeSet::from([1, 2]))]);
        assert_eq!(session.requests(&both).len(), 1);
        let added = Filters::from([(Wire::Orderbook, BTreeSet::from([1, 2, 3]))]);
        assert_eq!(
            session.requests(&added),
            vec![
                json!({"method":"subscribe","params":{"channel":"orderbook","market_ids":[3]}})
                    .to_string()
            ]
        );
        let fewer = Filters::from([(Wire::Orderbook, BTreeSet::from([2]))]);
        assert_eq!(
            session.requests(&fewer),
            vec![
                json!({"method":"unsubscribe","params":{"channel":"orderbook"}}).to_string(),
                json!({"method":"subscribe","params":{"channel":"orderbook","market_ids":[2]}})
                    .to_string(),
            ]
        );
        assert_eq!(
            session.requests(&Filters::new()),
            vec![json!({"method":"unsubscribe","params":{"channel":"orderbook"}}).to_string()]
        );
    }

    #[test]
    fn acknowledgements_match_requests_in_order() -> anyhow::Result<()> {
        let mut session = Session::default();
        let one = Filters::from([
            (Wire::Trades, BTreeSet::from([1])),
            (Wire::Orderbook, BTreeSet::from([1])),
        ]);
        let two = Filters::from([
            (Wire::Trades, BTreeSet::from([1, 2])),
            (Wire::Orderbook, BTreeSet::from([1, 2])),
        ]);
        assert_eq!(session.requests(&one).len(), 2);
        assert_eq!(session.requests(&two).len(), 2);
        for (channel, ids) in [
            ("trades", &[1][..]),
            ("orderbook", &[1]),
            ("trades", &[1, 2]),
            ("orderbook", &[2]),
        ] {
            let text = ack(channel, ids);
            session.acknowledged(&serde_json::from_str(&text)?, &text)?;
        }
        assert!(session.pending.is_empty());
        session.requests(&one);
        let text = ack("trades", &[1, 2]);
        assert!(
            session
                .acknowledged(&serde_json::from_str(&text)?, &text)
                .is_err()
        );
        Ok(())
    }

    #[tokio::test]
    async fn joining_a_mirrored_book_publishes_its_state() -> anyhow::Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let url_ws = format!("ws://{}", listener.local_addr()?);
        let server = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await?;
            let mut ws = accept_async(tcp).await?;
            next_text(&mut ws).await?;
            ws.send(Message::text(snapshot(10))).await?;
            ws.send(Message::text(ack("orderbook", &[1]))).await?;
            serve_quietly(&mut ws).await;
            anyhow::Ok(())
        });
        let (tx, mut events) = mpsc::unbounded_channel();
        let cancel = CancellationToken::new();
        let stream = stream(url_ws, EventSender::from(tx), cancel.clone())?;
        let id = spec()?.id;
        let (demand, rx) = watch::channel(Demand::from([(Channel::Quotes, id)]));
        let task = tokio::spawn(stream.connect_and_run(rx).await?);
        let mut next = async || -> anyhow::Result<Data> {
            match timeout(Duration::from_secs(5), events.recv())
                .await?
                .context("feed ended")?
            {
                DataEvent::Data(data) => Ok(data),
                _ => anyhow::bail!("unexpected event"),
            }
        };
        let Data::Quote(first) = next().await? else {
            anyhow::bail!("expected the first quote");
        };
        demand.send_modify(|demand| {
            demand.insert((Channel::Book, id));
        });
        let Data::BookDeltas(book) = next().await? else {
            anyhow::bail!("expected a book snapshot");
        };
        let actions: Vec<_> = book.deltas.iter().map(|delta| delta.action).collect();
        assert_eq!(actions, vec![Clear, Add, Add]);
        assert_eq!(book.sequence >> 20, 10);
        demand.send_modify(|demand| {
            demand.remove(&(Channel::Quotes, id));
        });
        sleep(Duration::from_millis(100)).await;
        demand.send_modify(|demand| {
            demand.insert((Channel::Quotes, id));
        });
        let Data::Quote(again) = next().await? else {
            anyhow::bail!("expected the quote again");
        };
        assert_eq!(again.bid_price, first.bid_price);
        assert_eq!(again.ask_price, first.ask_price);
        cancel.cancel();
        task.await?;
        server.await??;
        Ok(())
    }

    fn trade(block: u64, id: &str) -> String {
        json!({"channel":"trades","type":"update","market_id":"1",
            "data":{"id":id,"maker_side":0,"price":"100.2","size":"0.004"},
            "block_number":block,"log_index":3,"worker_timestamp":"5"})
        .to_string()
    }

    async fn serve_quietly(ws: &mut WebSocketStream<TcpStream>) {
        while let Some(Ok(message)) = ws.next().await {
            if message.is_close() {
                break;
            }
        }
    }

    #[tokio::test]
    async fn system_snapshot_publishes_status_once() -> anyhow::Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let url_ws = format!("ws://{}", listener.local_addr()?);
        let system = |phase: &str, active: bool| {
            json!({"channel":"system","type":"snapshot","data":{"is_maintenance_mode":active,
                "message":"upgrade","maintenance_phase":phase,"market_warnings":[]},
                "worker_timestamp":"1795982499649118753"})
            .to_string()
        };
        let server = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await?;
            let mut ws = accept_async(tcp).await?;
            assert_eq!(
                next_text(&mut ws).await?,
                json!({"method":"subscribe","params":{"channel":"system"}})
            );
            ws.send(Message::text(system("none", false))).await?;
            ws.send(Message::text(
                json!({"type":"subscribed","method":"subscribe","status":"success","channel":"system","data":{}}).to_string(),
            ))
            .await?;
            ws.send(Message::text(system("none", false))).await?;
            ws.send(Message::text(system("active", true))).await?;
            serve_quietly(&mut ws).await;
            anyhow::Ok(())
        });
        let (tx, mut events) = mpsc::unbounded_channel();
        let cancel = CancellationToken::new();
        let stream = stream(url_ws, EventSender::from(tx), cancel.clone())?;
        let (_demand, rx) = watch::channel(Demand::from([(Channel::Status, spec()?.id)]));
        let task = tokio::spawn(stream.connect_and_run(rx).await?);
        let mut actions = Vec::new();
        while actions.len() < 2 {
            let Some(DataEvent::Data(Data::InstrumentStatus(status))) =
                timeout(Duration::from_secs(5), events.recv()).await?
            else {
                anyhow::bail!("expected a status");
            };
            actions.push((status.action, status.trading_event.map(|e| e.to_string())));
        }
        assert_eq!(
            actions,
            vec![
                (Trading, Some("none".to_owned())),
                (Pause, Some("active".to_owned()))
            ]
        );
        cancel.cancel();
        task.await?;
        server.abort();
        Ok(())
    }

    fn two_markets() -> anyhow::Result<watch::Receiver<Markets>> {
        let btc = spec()?;
        let eth = MarketSpec {
            id: crate::instrument_id("ETH")?,
            market_id: 2,
            ..btc
        };
        let map = MarketMap {
            by_market: HashMap::from([(1, btc), (2, eth)]),
        };
        Ok(watch::channel(std::sync::Arc::new(map)).1)
    }

    #[tokio::test]
    async fn late_status_subscriber_sees_active_maintenance() -> anyhow::Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let url_ws = format!("ws://{}", listener.local_addr()?);
        let server = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await?;
            let mut ws = accept_async(tcp).await?;
            next_text(&mut ws).await?;
            ws.send(Message::text(
                json!({"channel":"system","type":"snapshot","data":{"is_maintenance_mode":true,
                    "message":"upgrade","maintenance_phase":"active","market_warnings":[]},
                    "worker_timestamp":"1795982499649118753"})
                .to_string(),
            ))
            .await?;
            ws.send(Message::text(
                json!({"type":"subscribed","method":"subscribe","status":"success","channel":"system","data":{}}).to_string(),
            ))
            .await?;
            serve_quietly(&mut ws).await;
            anyhow::Ok(())
        });
        let (tx, mut events) = mpsc::unbounded_channel();
        let cancel = CancellationToken::new();
        let mut stream = stream(url_ws, EventSender::from(tx), cancel.clone())?;
        stream.markets = two_markets()?;
        let (btc, eth) = (spec()?.id, crate::instrument_id("ETH")?);
        let (demand, rx) = watch::channel(Demand::from([(Channel::Status, btc)]));
        let task = tokio::spawn(stream.connect_and_run(rx).await?);
        let mut next = async || -> anyhow::Result<nautilus_model::data::InstrumentStatus> {
            match timeout(Duration::from_secs(5), events.recv()).await? {
                Some(DataEvent::Data(Data::InstrumentStatus(status))) => Ok(status),
                other => anyhow::bail!("expected a status, got {other:?}"),
            }
        };
        let first = next().await?;
        assert_eq!((first.instrument_id, first.action), (btc, Pause));
        demand.send_modify(|demand| {
            demand.insert((Channel::Status, eth));
        });
        let late = next().await?;
        assert_eq!((late.instrument_id, late.action), (eth, Pause));
        cancel.cancel();
        task.await?;
        server.abort();
        Ok(())
    }

    #[tokio::test]
    async fn reconnect_resubscribes_and_streams_trades_once() -> anyhow::Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let url_ws = format!("ws://{}", listener.local_addr()?);
        let server = tokio::spawn(async move {
            for (block, id) in [(5, "0xaa-0x01"), (9, "0xcc-0x03")] {
                let (tcp, _) = listener.accept().await?;
                let mut ws = accept_async(tcp).await?;
                next_text(&mut ws).await?;
                ws.send(Message::text(ack("trades", &[1]))).await?;
                ws.send(Message::text(trade(5, "0xaa-0x01"))).await?;
                ws.send(Message::text(trade(block, id))).await?;
                if block == 9 {
                    serve_quietly(&mut ws).await;
                } else {
                    sleep(Duration::from_millis(100)).await;
                }
            }
            anyhow::Ok(())
        });
        let (tx, mut events) = mpsc::unbounded_channel();
        let cancel = CancellationToken::new();
        let stream = stream(url_ws, EventSender::from(tx), cancel.clone())?;
        let (_demand, rx) = watch::channel(Demand::from([(Channel::Trades, spec()?.id)]));
        let task = tokio::spawn(stream.connect_and_run(rx).await?);
        let mut blocks = Vec::new();
        while blocks.len() < 2 {
            match timeout(Duration::from_secs(8), events.recv()).await? {
                Some(DataEvent::Data(Data::Trade(trade))) => blocks.push(
                    trade
                        .trade_id
                        .as_str()
                        .split('-')
                        .next()
                        .unwrap_or_default()
                        .to_owned(),
                ),
                other => anyhow::bail!("unexpected {other:?}"),
            }
        }
        assert_eq!(blocks, ["5", "9"]);
        assert!(
            timeout(Duration::from_millis(500), events.recv())
                .await
                .is_err(),
            "a trade was published twice"
        );
        cancel.cancel();
        task.await?;
        server.abort();
        Ok(())
    }
}
