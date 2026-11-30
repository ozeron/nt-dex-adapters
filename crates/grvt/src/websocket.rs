//! Public GRVT market-data socket (`/ws/full`, JSON-RPC `subscribe`).
//!
//! Nautilus channels map onto four venue streams: depth to `v1.book.d@<rate>` (full-depth
//! snapshot, then deltas), trades to `v1.trade@<snapshot>`, quotes/mark/index to the raw
//! `v1.mini.d@0` and funding to `v1.ticker.d@1000`. Every subscribe asks for global sequence
//! numbers. Its reply, and the single book, mini or ticker snapshot, must arrive within the I/O
//! timeout. Trade snapshots are not timed: the venue paces up to 500 historical prints per
//! selector, and on 2026-11-30 some took longer than 15 seconds.
//! - A broken `prev_sequence_number` chain, a delta before its snapshot, or a book, mini or ticker
//!   payload that does not decode resubscribes only that selector on the same socket. Its next
//!   snapshot replaces the state (a book restarts with a Clear) and a trade snapshot recovers
//!   missed prints. Other selectors keep streaming.
//! - More than `MAX_RESYNCS` resubscriptions of one selector within `RESYNC_WINDOW`, a missing
//!   reply or snapshot, a heartbeat timeout or a close reconnects with backoff and resubscribes
//!   everything.
//! - A misfit trade payload is logged with its raw frame and dropped. Set `debug_frames` to log
//!   every raw frame.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    time::Duration,
};

use anyhow::Context;
use futures_util::{SinkExt, StreamExt};
use nautilus_common::{live::sender::EventSender, messages::DataEvent};
use nautilus_core::{UnixNanos, time::get_atomic_clock_realtime};
use nautilus_model::{data::Data, identifiers::InstrumentId};
use serde_json::json;
use tokio::{
    net::TcpStream,
    sync::watch,
    time::{Instant, interval, sleep, timeout},
};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async, tungstenite::Message};
use tokio_util::sync::CancellationToken;

use crate::{
    config::GrvtDataClientConfig,
    parse::{
        self, Channel, Frame, Funding, Prices, Stream, TickSpec, TopOfBook, WireBook, WireTrade,
    },
    sync::{Selector, Step, TradeWatermark},
};

const MAX_RESYNCS: usize = 3;
const RESYNC_WINDOW: Duration = Duration::from_mins(1);

pub(crate) type Demand = BTreeSet<(Channel, InstrumentId)>;
type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;
type Wire = BTreeSet<(Stream, InstrumentId)>;
type Key = (Stream, String);

pub(crate) struct Feed {
    pub config: GrvtDataClientConfig,
    pub instruments: HashMap<String, TickSpec>,
    pub sender: EventSender<DataEvent>,
    pub cancel: CancellationToken,
}

#[derive(Default)]
struct Continuity {
    trades: HashMap<InstrumentId, TradeWatermark>,
}

#[derive(Default)]
struct Connection {
    selectors: HashMap<Key, Selector>,
    pending: HashMap<Key, Instant>,
    resyncs: HashMap<Key, Vec<Instant>>,
    tops: HashMap<InstrumentId, TopOfBook>,
    funding: HashMap<InstrumentId, Funding>,
}

struct Resync {
    key: Key,
    id: InstrumentId,
    reason: String,
}

fn subscribe(request: u32, stream: Stream, selectors: &[String]) -> serde_json::Value {
    json!({"jsonrpc": "2.0", "method": "subscribe", "id": request,
        "params": {"stream": stream.wire(), "selectors": selectors,
            "use_global_sequence_number": true}})
}

fn wire(demand: &Demand) -> Wire {
    demand
        .iter()
        .map(|&(channel, id)| (channel.stream(), id))
        .collect()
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
            let mut continuity = Continuity::default();
            loop {
                let started = Instant::now();
                let run = async {
                    let connection = match socket.take() {
                        Some(s) => s,
                        None => self.open().await?,
                    };
                    self.serve(connection, &mut rx, &mut continuity).await
                };
                tokio::select! {
                    () = self.cancel.cancelled() => break,
                    result = run => match result {
                        Ok(()) => break,
                        Err(error) => log::warn!("GRVT public feed interrupted: {error:#}"),
                    }
                }
                for watermark in continuity.trades.values_mut() {
                    watermark.resubscribed();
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
        request: &mut u32,
    ) -> anyhow::Result<()> {
        for (method, changes) in [
            ("unsubscribe", active.difference(wanted)),
            ("subscribe", wanted.difference(active)),
        ] {
            let mut by_stream = BTreeMap::<Stream, Vec<InstrumentId>>::new();
            for &(stream, id) in changes {
                by_stream.entry(stream).or_default().push(id);
            }
            for (stream, ids) in by_stream {
                let selectors: Vec<String> =
                    ids.iter().map(|&id| self.selector(stream, id)).collect();
                for (selector, &id) in selectors.iter().zip(&ids) {
                    let key = (stream, selector.clone());
                    if method == "subscribe" {
                        state.pending.insert(key, Instant::now());
                    } else {
                        state.pending.remove(&key);
                        state.selectors.remove(&key);
                        if stream == Stream::Trade {
                            continuity.trades.remove(&id);
                        }
                    }
                }
                *request = request.wrapping_add(1);
                let frame = if method == "subscribe" {
                    subscribe(*request, stream, &selectors)
                } else {
                    json!({"jsonrpc": "2.0", "method": method, "id": *request,
                        "params": {"stream": stream.wire(), "selectors": selectors}})
                };
                self.send(ws, frame).await?;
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
        request: &mut u32,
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
        state
            .selectors
            .entry(key.clone())
            .or_default()
            .resubscribing();
        if *stream == Stream::Trade {
            continuity.trades.entry(id).or_default().resubscribed();
        }
        state.pending.insert(key.clone(), Instant::now());
        *request = request.wrapping_add(1);
        self.send(
            ws,
            subscribe(*request, *stream, std::slice::from_ref(selector)),
        )
        .await
    }

    async fn serve(
        &self,
        mut ws: Socket,
        rx: &mut watch::Receiver<Demand>,
        continuity: &mut Continuity,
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
        let mut request = 0_u32;
        let mut state = Connection::default();
        let mut active = Wire::new();
        loop {
            let demand = rx.borrow_and_update().clone();
            let wanted = wire(&demand);
            self.resubscribe(
                &mut ws,
                &active,
                &wanted,
                &mut state,
                continuity,
                &mut request,
            )
            .await?;
            active = wanted;
            loop {
                tokio::select! {
                    change = rx.changed() => {
                        if change.is_err() {
                            return Ok(());
                        }
                        break;
                    }
                    _ = health.tick() => {
                        if let Some(((stream, selector), _)) = state.pending.iter().find(|(_, since)| since.elapsed() >= io_timeout) {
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
                                if let Some(resync) = resync {
                                    self.resync(&mut ws, resync, &mut state, continuity, &mut request).await?;
                                }
                            }
                            Message::Pong(payload) if payload.as_ref() == ping_id.to_be_bytes() => awaiting_pong = false,
                            Message::Close(frame) => anyhow::bail!("GRVT closed connection: {frame:?}"),
                            Message::Ping(_) => timeout(io_timeout, ws.flush()).await??,
                            _ => {}
                        }
                    }
                }
            }
        }
    }

    fn frame(
        &self,
        text: &str,
        demand: &Demand,
        state: &mut Connection,
        continuity: &mut Continuity,
    ) -> anyhow::Result<(Vec<Data>, Option<Resync>)> {
        let received = get_atomic_clock_realtime().get_time_ns();
        if self.config.debug_frames {
            log::debug!("GRVT raw: {text}");
        }
        let (stream, selector, sequence, prev, feed) = match parse::frame(text)? {
            Frame::Subscribed(result) => {
                let stream = Stream::from_wire(result.stream).context("unknown GRVT stream")?;
                for (sub, latest, snapshots) in result.anchors()? {
                    let key = (stream, sub.to_owned());
                    if state.pending.contains_key(&key) {
                        if snapshots == 0 || stream == Stream::Trade {
                            state.pending.remove(&key);
                        }
                        state.selectors.entry(key).or_default().acknowledged(latest);
                    }
                }
                return Ok((Vec::new(), None));
            }
            Frame::Other => return Ok((Vec::new(), None)),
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
            return Ok((Vec::new(), None));
        };
        let step = entry.step(sequence, prev);
        let anchor = entry.anchor();
        let spec = *self
            .instruments
            .get(parse::selector_instrument(selector))
            .with_context(|| format!("unknown GRVT selector {selector}"))?;
        let resync = |reason: String| {
            Ok((
                Vec::new(),
                Some(Resync {
                    key: key.clone(),
                    id: spec.id,
                    reason,
                }),
            ))
        };
        match step {
            Step::Skip => {
                log::debug!("GRVT skipped {} {selector} {sequence}", stream.wire());
                return Ok((Vec::new(), None));
            }
            Step::Gap => {
                return resync(format!(
                    "sequence {sequence} with prev {prev} broke the chain"
                ));
            }
            Step::Snapshot => {
                state.pending.remove(&key);
            }
            Step::Deliver => {}
        }
        let snapshot = step == Step::Snapshot;
        let sequence = if snapshot {
            anchor.context("GRVT snapshot before its reply")?
        } else {
            sequence
        };
        match Self::payload(
            stream, feed, snapshot, sequence, spec, demand, state, continuity, received,
        ) {
            Ok(data) => Ok((data, None)),
            Err(error) if stream == Stream::Trade => {
                log::warn!(
                    "GRVT {} {} message quarantined: {error:#}; raw={text}",
                    stream.wire(),
                    spec.id
                );
                Ok((Vec::new(), None))
            }
            Err(error) => resync(format!(
                "{} frame rejected: {error:#}; raw={text}",
                stream.wire()
            )),
        }
    }

    #[expect(clippy::too_many_arguments, reason = "one decoder per stream state")]
    fn payload(
        stream: Stream,
        feed: &str,
        snapshot: bool,
        sequence: u64,
        spec: TickSpec,
        demand: &Demand,
        state: &mut Connection,
        continuity: &mut Continuity,
        received: UnixNanos,
    ) -> anyhow::Result<Vec<Data>> {
        match stream {
            Stream::Trade => {
                let trade: WireTrade = serde_json::from_str(feed)?;
                let key = trade.key()?;
                let watermark = continuity.trades.entry(spec.id).or_default();
                let fresh = if snapshot {
                    watermark.snapshot(key)
                } else {
                    watermark.live(key)
                };
                if !fresh || !demand.contains(&(Channel::Trades, spec.id)) {
                    return Ok(Vec::new());
                }
                Ok(vec![Data::Trade(trade.tick(spec, received)?)])
            }
            Stream::Mini => state.tops.entry(spec.id).or_default().apply(
                feed,
                snapshot,
                spec,
                Prices {
                    quote: demand.contains(&(Channel::Quotes, spec.id)),
                    mark: demand.contains(&(Channel::Mark, spec.id)),
                    index: demand.contains(&(Channel::Index, spec.id)),
                },
                received,
            ),
            Stream::Ticker => Ok(state
                .funding
                .entry(spec.id)
                .or_default()
                .apply(feed, snapshot, spec, received)?
                .filter(|_| demand.contains(&(Channel::Funding, spec.id)))
                .map(Data::FundingRate)
                .into_iter()
                .collect()),
            Stream::Book => {
                let book: WireBook = serde_json::from_str(feed)?;
                let deltas = if snapshot {
                    Some(book.snapshot(spec, sequence, received)?)
                } else {
                    book.update(spec, sequence, received)?
                };
                Ok(deltas
                    .filter(|_| demand.contains(&(Channel::Depth, spec.id)))
                    .map(|deltas| Data::BookDeltas(Box::new(deltas)))
                    .into_iter()
                    .collect())
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nautilus_model::enums::BookAction;
    use tokio::{net::TcpListener, sync::mpsc};
    use tokio_tungstenite::accept_async;

    fn spec() -> anyhow::Result<TickSpec> {
        Ok(TickSpec {
            id: crate::instrument_id("BTC_USDT_Perp")?,
            tick: "0.1".parse().map_err(anyhow::Error::msg)?,
            lot: "0.001".parse().map_err(anyhow::Error::msg)?,
            funding_minutes: Some(480),
        })
    }

    fn feed(
        url_ws: String,
        cancel: &CancellationToken,
    ) -> anyhow::Result<(Feed, mpsc::UnboundedReceiver<DataEvent>)> {
        let spec = spec()?;
        let (tx, events) = mpsc::unbounded_channel();
        Ok((
            Feed {
                config: GrvtDataClientConfig {
                    url_ws,
                    io_timeout_secs: 2,
                    heartbeat_secs: 1,
                    pong_timeout_secs: 1,
                    ..Default::default()
                },
                instruments: HashMap::from([("BTC_USDT_Perp".to_owned(), spec)]),
                sender: EventSender::from(tx),
                cancel: cancel.clone(),
            },
            events,
        ))
    }

    fn ack(stream: &str, selector: &str, latest: u64, snapshots: u64) -> Message {
        Message::text(
            json!({"jsonrpc":"2.0","result":{"stream":stream,"subs":[selector],"unsubs":[],
                "num_snapshots":[snapshots],"first_sequence_number":["0"],
                "latest_sequence_number":[latest.to_string()]},"id":1,"method":"subscribe"})
            .to_string(),
        )
    }

    fn book(sequence: u64, prev: u64, bids: &[(&str, &str)], asks: &[(&str, &str)]) -> Message {
        let levels = |side: &[(&str, &str)]| {
            side.iter()
                .map(|(price, size)| json!({"price":price,"size":size,"num_orders":1}))
                .collect::<Vec<_>>()
        };
        Message::text(
            json!({"stream":"v1.book.d","selector":"BTC_USDT_Perp@100","sequence_number":sequence.to_string(),
                "feed":{"event_time":"1795983074100000477","instrument":"BTC_USDT_Perp",
                "bids":levels(bids),"asks":levels(asks)},
                "prev_sequence_number":prev.to_string()})
            .to_string(),
        )
    }

    fn trade(sequence: u64, prev: u64, id: &str) -> Message {
        Message::text(
            json!({"stream":"v1.trade","selector":"BTC_USDT_Perp@500","sequence_number":sequence.to_string(),
                "feed":{"event_time":"1795980218389400501","instrument":"BTC_USDT_Perp","is_taker_buyer":true,
                "size":"0.002","price":"60383.0","mark_price":"60383.531548031","index_price":"60413.762871444",
                "interest_rate":"0.0","forward_price":"0.0","trade_id":id,"venue":"ORDERBOOK","is_rpi":false},
                "prev_sequence_number":prev.to_string()})
            .to_string(),
        )
    }

    async fn subscribed(
        socket: &mut WebSocketStream<TcpStream>,
    ) -> anyhow::Result<serde_json::Value> {
        loop {
            let request = socket.next().await.context("missing subscribe")??;
            if request.is_text() {
                return Ok(serde_json::from_str(request.to_text()?)?);
            }
        }
    }

    async fn drain(mut socket: WebSocketStream<TcpStream>) {
        while let Some(Ok(message)) = socket.next().await {
            if message.is_close() {
                break;
            }
        }
    }

    async fn books(
        events: &mut mpsc::UnboundedReceiver<DataEvent>,
        count: usize,
    ) -> anyhow::Result<Vec<(BookAction, u64)>> {
        let mut seen = Vec::new();
        for _ in 0..count {
            let event = timeout(Duration::from_secs(5), events.recv())
                .await?
                .context("missing book")?;
            let DataEvent::Data(Data::BookDeltas(batch)) = event else {
                anyhow::bail!("unexpected event")
            };
            let first = batch.deltas.first().context("empty batch")?;
            seen.push((first.action, batch.sequence));
        }
        Ok(seen)
    }

    #[tokio::test]
    async fn gap_resubscribes_one_selector_and_book_restarts_from_clear() -> anyhow::Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let url_ws = format!("ws://{}", listener.local_addr()?);
        let server = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await?;
            let mut socket = accept_async(tcp).await?;
            let expected = json!({"stream":"v1.book.d","selectors":["BTC_USDT_Perp@100"],
                "use_global_sequence_number":true});
            assert_eq!(
                subscribed(&mut socket).await?.get("params"),
                Some(&expected)
            );
            socket
                .send(ack("v1.book.d", "BTC_USDT_Perp@100", 10, 1))
                .await?;
            socket
                .send(book(0, 0, &[("100.0", "1.0")], &[("100.1", "2.0")]))
                .await?;
            socket.send(book(11, 10, &[("100.0", "0.0")], &[])).await?;
            socket.send(book(11, 10, &[("100.0", "0.0")], &[])).await?;
            socket.send(book(13, 12, &[], &[("100.2", "1.5")])).await?;
            assert_eq!(
                subscribed(&mut socket).await?.get("params"),
                Some(&expected)
            );
            socket.send(book(14, 13, &[], &[("100.3", "1.5")])).await?;
            socket
                .send(ack("v1.book.d", "BTC_USDT_Perp@100", 20, 1))
                .await?;
            socket
                .send(book(0, 0, &[("99.9", "1.0")], &[("100.1", "2.0")]))
                .await?;
            socket.send(book(21, 18, &[("100.0", "0.5")], &[])).await?;
            drain(socket).await;
            anyhow::Ok(listener)
        });
        let cancel = CancellationToken::new();
        let (feed, mut events) = feed(url_ws, &cancel)?;
        let (_demand, rx) = watch::channel(Demand::from([(Channel::Depth, spec()?.id)]));
        let task = tokio::spawn(feed.connect_and_run(rx).await?);
        assert_eq!(
            books(&mut events, 4).await?,
            [
                (BookAction::Clear, 10),
                (BookAction::Delete, 11),
                (BookAction::Clear, 20),
                (BookAction::Update, 21),
            ]
        );
        cancel.cancel();
        task.await?;
        let listener = server.await??;
        assert!(
            timeout(Duration::from_millis(100), listener.accept())
                .await
                .is_err(),
            "the socket must stay up"
        );
        Ok(())
    }

    #[tokio::test]
    async fn repeated_gaps_on_one_selector_reconnect() -> anyhow::Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let url_ws = format!("ws://{}", listener.local_addr()?);
        let server = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await?;
            let mut socket = accept_async(tcp).await?;
            let mut requests = 0;
            while subscribed(&mut socket).await.is_ok() {
                requests += 1;
                socket
                    .send(ack("v1.book.d", "BTC_USDT_Perp@100", 10, 1))
                    .await?;
                socket
                    .send(book(0, 0, &[("100.0", "1.0")], &[("100.1", "2.0")]))
                    .await?;
                socket.send(book(13, 12, &[], &[])).await?;
            }
            let (tcp, _) = listener.accept().await?;
            accept_async(tcp).await?;
            anyhow::Ok(requests)
        });
        let cancel = CancellationToken::new();
        let (feed, _events) = feed(url_ws, &cancel)?;
        let (_demand, rx) = watch::channel(Demand::from([(Channel::Depth, spec()?.id)]));
        let task = tokio::spawn(feed.connect_and_run(rx).await?);
        let requests = timeout(Duration::from_secs(5), server).await???;
        assert_eq!(requests, MAX_RESYNCS + 1);
        cancel.cancel();
        task.await?;
        Ok(())
    }

    #[tokio::test]
    async fn reconnect_and_resubscribe_snapshots_recover_missed_trades_once() -> anyhow::Result<()>
    {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let url_ws = format!("ws://{}", listener.local_addr()?);
        let server = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await?;
            let mut socket = accept_async(tcp).await?;
            subscribed(&mut socket).await?;
            socket
                .send(ack("v1.trade", "BTC_USDT_Perp@500", 2, 2))
                .await?;
            socket.send(trade(0, 0, "1-1")).await?;
            socket.send(trade(0, 0, "2-1")).await?;
            socket.send(trade(3, 2, "3-1")).await?;
            socket.close(None).await?;
            let (tcp, _) = listener.accept().await?;
            let mut socket = accept_async(tcp).await?;
            subscribed(&mut socket).await?;
            socket
                .send(ack("v1.trade", "BTC_USDT_Perp@500", 8, 4))
                .await?;
            for id in ["2-1", "3-1", "4-1", "4-2"] {
                socket.send(trade(0, 0, id)).await?;
            }
            socket.send(trade(9, 8, "4-2")).await?;
            socket.send(trade(10, 9, "5-1")).await?;
            socket.send(trade(12, 11, "6-2")).await?;
            subscribed(&mut socket).await?;
            socket
                .send(ack("v1.trade", "BTC_USDT_Perp@500", 12, 3))
                .await?;
            for id in ["5-1", "6-1", "6-2"] {
                socket.send(trade(0, 0, id)).await?;
            }
            drain(socket).await;
            anyhow::Ok(())
        });
        let cancel = CancellationToken::new();
        let (feed, mut events) = feed(url_ws, &cancel)?;
        let (_demand, rx) = watch::channel(Demand::from([(Channel::Trades, spec()?.id)]));
        let task = tokio::spawn(feed.connect_and_run(rx).await?);
        let mut ids = Vec::new();
        for _ in 0..6 {
            let Some(DataEvent::Data(Data::Trade(tick))) =
                timeout(Duration::from_secs(5), events.recv()).await?
            else {
                anyhow::bail!("missing trade");
            };
            ids.push(tick.trade_id.to_string());
        }
        assert_eq!(ids, ["3-1", "4-1", "4-2", "5-1", "6-1", "6-2"]);
        assert!(
            timeout(Duration::from_millis(300), events.recv())
                .await
                .is_err()
        );
        cancel.cancel();
        task.await?;
        server.abort();
        Ok(())
    }

    async fn served(case: &'static str, channel: Channel) -> anyhow::Result<Option<anyhow::Error>> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let url_ws = format!("ws://{}", listener.local_addr()?);
        let server = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await?;
            let mut socket = accept_async(tcp).await?;
            subscribed(&mut socket).await?;
            match case {
                "no reply" => {}
                "no mini snapshot" => {
                    socket
                        .send(ack("v1.mini.d", "BTC_USDT_Perp@0", 1, 1))
                        .await?;
                }
                "slow trade snapshot" => {
                    socket
                        .send(ack("v1.trade", "BTC_USDT_Perp@500", 1, 500))
                        .await?;
                }
                _ => {
                    socket
                        .send(ack("v1.mini.d", "BTC_USDT_Perp@0", 1, 0))
                        .await?;
                    loop {
                        socket.send(Message::text("{}")).await?;
                        sleep(Duration::from_millis(200)).await;
                    }
                }
            }
            drain(socket).await;
            anyhow::Ok(())
        });
        let cancel = CancellationToken::new();
        let (feed, _events) = feed(url_ws, &cancel)?;
        let (_demand, mut rx) = watch::channel(Demand::from([(channel, spec()?.id)]));
        let socket = feed.open().await?;
        let result = timeout(
            Duration::from_secs(4),
            feed.serve(socket, &mut rx, &mut Continuity::default()),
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
    async fn slow_trade_snapshot_keeps_the_socket() -> anyhow::Result<()> {
        let error = served("slow trade snapshot", Channel::Trades).await?;
        assert!(error.is_none(), "{error:?}");
        Ok(())
    }
}
