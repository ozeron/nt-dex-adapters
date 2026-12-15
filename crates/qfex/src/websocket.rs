//! Public MDS. All data channels share the connection sequence.
//! Each level2 pulse carries the whole displayed book. `handover::Output` publishes only the
//! levels that changed since the last published book, and a full snapshot after each subscribe,
//! depth change, reconnect, sequence gap (which reconnects) and planned handover.
//! A payload that does not fit its instrument (for example a size off the declared lot)
//! is counted and skipped. Raw frames require debug mode. Transport, sequence and
//! subscription failures still reconnect. A failed replacement leaves the active socket
//! and its loss counters untouched.
mod handover;

use std::{
    collections::{BTreeSet, HashMap},
    time::Duration,
};

use crate::{
    config::QfexDataClientConfig,
    parse::{Channel, ReferencePrice, TickSpec, WireBook, WireFunding, WireTrade},
};
use anyhow::Context;
use futures_util::{SinkExt, StreamExt};
use nautilus_common::{live::sender::EventSender, messages::DataEvent};
use nautilus_core::time::get_atomic_clock_realtime;
use nautilus_model::{data::Data, identifiers::InstrumentId};
use serde::Deserialize;
use serde_json::json;
use tokio::{
    net::TcpStream,
    sync::watch,
    time::{Instant, interval, sleep, timeout},
};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async, tungstenite::Message};
use tokio_util::sync::CancellationToken;

pub(crate) type Demand = HashMap<(Channel, InstrumentId), Want>;
type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;
type Subscriptions = BTreeSet<(Channel, InstrumentId)>;

pub(crate) struct Stream {
    pub config: QfexDataClientConfig,
    pub instruments: HashMap<String, TickSpec>,
    pub sender: EventSender<DataEvent>,
    pub cancel: CancellationToken,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct Want {
    pub limit: Option<u16>,
    pub generation: u64,
}

#[derive(Deserialize)]
struct Envelope<'a> {
    #[serde(rename = "type")]
    kind: &'a str,
    symbol: Option<&'a str>,
    sequence: Option<u64>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Source {
    Active,
    Replacement,
}

#[derive(Default)]
struct SubscriptionHealth {
    pending: HashMap<(Channel, InstrumentId), Instant>,
    pulses: HashMap<(Channel, InstrumentId), Option<Instant>>,
}

#[derive(Deserialize)]
struct Acknowledgement<'a> {
    #[serde(borrow)]
    channels: Vec<&'a str>,
    #[serde(borrow)]
    symbols: Vec<&'a str>,
}

impl SubscriptionHealth {
    fn acknowledged(&mut self, text: &str) -> anyhow::Result<()> {
        let response: Acknowledgement = serde_json::from_str(text)?;
        for symbol in response.symbols {
            let id = crate::instrument_id(symbol)?;
            for &channel in &response.channels {
                if let Some(kind) = Channel::from_wire(channel)
                    && self.pending.remove(&(kind, id)).is_some()
                    && kind.checks_pulses()
                {
                    self.pulses.insert((kind, id), Some(Instant::now()));
                }
            }
        }
        Ok(())
    }

    fn check(&mut self, limit: Duration) -> anyhow::Result<()> {
        for ((channel, id), since) in &self.pending {
            anyhow::ensure!(
                since.elapsed() < limit,
                "QFEX {} acknowledgement timeout for {id}",
                channel.wire()
            );
        }
        for ((kind, id), since) in &mut self.pulses {
            if since.is_some_and(|last| last.elapsed() >= limit) {
                log::warn!("QFEX {} stale for {id}", kind.wire());
                *since = None;
            }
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
            let mut output = handover::Output::default();
            loop {
                let started = Instant::now();
                let run = async {
                    let connection = match socket.take() {
                        Some(s) => s,
                        None => self.open().await?,
                    };
                    self.serve(connection, &mut rx, &mut output).await
                };
                tokio::select! {
                    () = self.cancel.cancelled() => break,
                    result = run => match result {
                        Ok(()) => break,
                        Err(error) => log::warn!("QFEX public feed interrupted: {error:#}"),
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

    async fn serve(
        &self,
        mut ws: Socket,
        rx: &mut watch::Receiver<Demand>,
        output: &mut handover::Output,
    ) -> anyhow::Result<()> {
        let io_timeout = Duration::from_secs(self.config.io_timeout_secs);
        let mut subscriptions = Subscriptions::new();
        let mut health = SubscriptionHealth::default();
        let mut health_timer = interval(Duration::from_secs(1));
        let mut ping = interval(Duration::from_secs(self.config.heartbeat_secs));
        ping.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let pong_timeout = Duration::from_secs(self.config.pong_timeout_secs);
        let deadline = sleep(pong_timeout);
        tokio::pin!(deadline);
        let mut awaiting_pong = false;
        let mut ping_id = 0_u64;
        let mut seq = None;
        output.new_epoch();
        loop {
            let demand = rx.borrow_and_update().clone();
            let wanted: Subscriptions = demand.keys().copied().collect();
            for (action, changes) in [
                ("unsubscribe", subscriptions.difference(&wanted)),
                ("subscribe", wanted.difference(&subscriptions)),
            ] {
                for &(ch, id) in changes {
                    let frame = json!({"type":action,"channels":[ch.wire()],"symbols":[id.symbol.as_str()]});
                    timeout(
                        Duration::from_secs(self.config.io_timeout_secs),
                        ws.send(Message::text(frame.to_string())),
                    )
                    .await??;
                    if action == "subscribe" {
                        health.pending.insert((ch, id), Instant::now());
                    } else {
                        health.pending.remove(&(ch, id));
                        health.pulses.remove(&(ch, id));
                    }
                }
            }
            subscriptions = wanted;
            let replacement = self.replacement(&demand);
            tokio::pin!(replacement);
            loop {
                tokio::select! {
                    result = &mut replacement => {
                        match result {
                            Ok(ready) => {
                                if rx.has_changed()? { break; }
                                if output.history_overflowed_since(ready.started) {
                                    log::warn!("QFEX overlap exceeded trade history; retaining active socket");
                                    break;
                                }
                                output.new_epoch();
                                for data in ready.bootstrap { output.publish(&self.sender, data, &demand)?; }
                                ws = ready.socket;
                                seq = ready.sequence;
                                health = ready.health;
                                awaiting_pong = false;
                                ping.reset_immediately();
                                log::info!("QFEX planned handover completed");
                            }
                            Err(error) => log::warn!("QFEX replacement unavailable; retaining active socket: {error:#}"),
                        }
                        break;
                    }
                    change = rx.changed() => {
                        if change.is_err() {
                            return Ok(());
                        }
                        break;
                    }
                    _ = health_timer.tick() => health.check(io_timeout)?,
                    () = &mut deadline, if awaiting_pong => anyhow::bail!("QFEX heartbeat timeout"),
                    _ = ping.tick(), if !awaiting_pong => {
                        ping_id = ping_id.wrapping_add(1);
                        timeout(io_timeout, ws.send(Message::Ping(ping_id.to_be_bytes().to_vec().into()))).await??;
                        deadline.as_mut().reset(Instant::now().checked_add(pong_timeout).context("invalid Pong deadline")?);
                        awaiting_pong = true;
                    }
                    incoming = ws.next() => {
                        let message = incoming.context("QFEX stream closed")??;
                        match message {
                            Message::Text(text) => {
                                if let Some(data) = self.frame(&text, &demand, &mut seq, &mut health, Source::Active).inspect_err(|_| { self.config.quarantined.gap(); })? {
                                    output.publish(&self.sender, data, &demand)?;
                                }
                            }
                            Message::Pong(payload) if payload.as_ref() == ping_id.to_be_bytes() => awaiting_pong = false,
                            Message::Close(_) => anyhow::bail!("QFEX closed connection"),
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
        last: &mut Option<u64>,
        health: &mut SubscriptionHealth,
        source: Source,
    ) -> anyhow::Result<Option<Data>> {
        let received = get_atomic_clock_realtime().get_time_ns();
        if self.config.debug_frames {
            log::debug!("QFEX raw: {text}");
        }
        let frame: Envelope = serde_json::from_str(text)?;
        match frame.kind {
            "subscribed" => {
                health.acknowledged(text)?;
                return Ok(None);
            }
            "error" => anyhow::bail!("QFEX subscription rejected"),
            _ => {}
        }
        let Some(channel) = Channel::from_wire(frame.kind) else {
            return Ok(None);
        };
        let seq = frame.sequence.context("missing QFEX sequence")?;
        if let Some(prior) = last.replace(seq)
            && prior.checked_add(1) != Some(seq)
        {
            anyhow::bail!("QFEX sequence discontinuity {prior} -> {seq}");
        }
        let spec = *self
            .instruments
            .get(frame.symbol.context("missing QFEX symbol")?)
            .context("unknown QFEX symbol")?;
        let key = (channel, spec.id);
        let Some(want) = demand.get(&key) else {
            return Ok(None);
        };
        match Self::payload(text, channel, spec, want.limit, received, health) {
            Ok(data) => Ok(data),
            Err(error) if source == Source::Replacement => Err(error),
            Err(error) => {
                if self.config.quarantined.add() {
                    log::warn!(
                        "QFEX {} {} message quarantined: {error:#}",
                        channel.wire(),
                        spec.id
                    );
                }
                Ok(None)
            }
        }
    }

    fn payload(
        text: &str,
        channel: Channel,
        spec: TickSpec,
        limit: Option<u16>,
        received: nautilus_core::UnixNanos,
        health: &mut SubscriptionHealth,
    ) -> anyhow::Result<Option<Data>> {
        let key = (channel, spec.id);
        let data = match channel {
            Channel::Trades => {
                Data::Trade(serde_json::from_str::<WireTrade>(text)?.tick(spec, received)?)
            }
            Channel::Mark | Channel::Index => {
                serde_json::from_str::<ReferencePrice>(text)?.update(spec.id, channel, received)?
            }
            Channel::Funding => Data::FundingRate(
                serde_json::from_str::<WireFunding>(text)?.update(spec.id, received)?,
            ),
            Channel::Depth | Channel::Quotes => {
                let book: WireBook = serde_json::from_str(text)?;
                if let Some(pulse) = health.pulses.get_mut(&key) {
                    *pulse = Some(Instant::now());
                }
                if channel == Channel::Quotes {
                    let Some(quote) = book.quote(spec, received)? else {
                        return Ok(None);
                    };
                    Data::Quote(quote)
                } else {
                    Data::BookDeltas(Box::new(book.snapshot(
                        spec,
                        received,
                        limit.context("missing QFEX depth limit")?,
                    )?))
                }
            }
        };
        Ok(Some(data))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nautilus_model::enums::BookAction;

    impl Want {
        const fn depth(limit: u16, generation: u64) -> Self {
            Self {
                limit: Some(limit),
                generation,
            }
        }

        const fn stream(generation: u64) -> Self {
            Self {
                limit: None,
                generation,
            }
        }
    }
    use tokio::{net::TcpListener, sync::mpsc};
    use tokio_tungstenite::accept_async;

    async fn check_connection(
        ack: &str,
        answer_pings: bool,
        expected: Option<&str>,
    ) -> anyhow::Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let url_ws = format!("ws://{}", listener.local_addr()?);
        let ack = ack.to_owned();
        let server = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await?;
            let mut ws = accept_async(tcp).await?;
            for _ in 0..2 {
                let _ = ws.next().await.context("missing subscription")??;
            }
            ws.send(Message::text(ack)).await?;
            if answer_pings {
                while let Some(Ok(_)) = ws.next().await {
                    ws.flush().await?;
                }
            } else {
                loop {
                    ws.send(Message::text(r#"{"type":"status"}"#)).await?;
                    sleep(Duration::from_millis(200)).await;
                }
            }
            anyhow::Ok(())
        });
        let id = crate::instrument_id("AAPL-USD")?;
        let (tx, _events) = mpsc::unbounded_channel();
        let stream = Stream {
            config: QfexDataClientConfig {
                url_ws,
                io_timeout_secs: 1,
                heartbeat_secs: 10,
                ..Default::default()
            },
            instruments: HashMap::new(),
            sender: EventSender::from(tx),
            cancel: CancellationToken::new(),
        };
        let (_demand, mut rx) = watch::channel(Demand::from([
            ((Channel::Depth, id), Want::depth(20, 0)),
            ((Channel::Trades, id), Want::stream(1)),
        ]));
        let outcome = timeout(
            Duration::from_secs(4),
            stream.serve(
                stream.open().await?,
                &mut rx,
                &mut handover::Output::default(),
            ),
        )
        .await;
        server.abort();
        if let Some(expected) = expected {
            let error = outcome?
                .err()
                .context("unhealthy subscription stayed connected")?;
            assert!(error.to_string().contains(expected), "{error}");
        } else {
            assert!(
                outcome.is_err(),
                "quiet connection ended early: {outcome:?}"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn trade_ack_does_not_confirm_book() -> anyhow::Result<()> {
        check_connection(
            r#"{"type":"subscribed","channels":["trade"],"symbols":["AAPL-USD"]}"#,
            true,
            Some("acknowledgement"),
        )
        .await
    }

    #[tokio::test]
    async fn pongs_keep_quiet_acknowledged_book_connected() -> anyhow::Result<()> {
        check_connection(
            r#"{"type":"subscribed","channels":["trade","level2"],"symbols":["AAPL-USD"]}"#,
            true,
            None,
        )
        .await
    }

    #[tokio::test]
    async fn incoming_text_does_not_mask_missing_pongs() -> anyhow::Result<()> {
        check_connection(
            r#"{"type":"subscribed","channels":["trade","level2"],"symbols":["AAPL-USD"]}"#,
            false,
            Some("heartbeat timeout"),
        )
        .await
    }

    #[tokio::test]
    async fn failed_candidate_retains_primary_and_overlap_trades_publish_once() -> anyhow::Result<()>
    {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let url_ws = format!("ws://{}", listener.local_addr()?);
        let spec = TickSpec {
            id: crate::instrument_id("US500-USD")?,
            tick: "0.1".parse().map_err(anyhow::Error::msg)?,
            lot: "0.001".parse().map_err(anyhow::Error::msg)?,
        };
        let trade = |seq, id| {
            Message::text(
                json!({"sequence":seq,"type":"trade","trade_id":id,
            "symbol":"US500-USD","time":"2026-11-28T00:00:00Z","size":"0.027","price":"7281.9",
            "side":"BUY","execution_type":"NEW"})
                .to_string(),
            )
        };
        let server = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await?;
            let mut primary = accept_async(tcp).await?;
            primary
                .next()
                .await
                .context("missing primary subscribe")??;
            let acknowledgement = Message::text(
                r#"{"type":"subscribed","channels":["trade"],"symbols":["US500-USD"]}"#,
            );
            primary.send(acknowledgement.clone()).await?;
            let (tcp, _) = listener.accept().await?;
            let mut rejected = accept_async(tcp).await?;
            rejected
                .next()
                .await
                .context("missing candidate subscribe")??;
            rejected.send(Message::text(r#"{"type":"error"}"#)).await?;
            let (tcp, _) = listener.accept().await?;
            primary.send(trade(1, "overlap")).await?;
            let mut candidate = accept_async(tcp).await?;
            candidate
                .next()
                .await
                .context("missing replacement subscribe")??;
            candidate.send(trade(1, "overlap")).await?;
            candidate.send(acknowledgement).await?;
            let ping = candidate.next().await.context("missing readiness Ping")??;
            assert!(ping.is_ping());
            candidate.flush().await?;
            candidate.send(trade(2, "replacement-only")).await?;
            while let Some(Ok(_)) = candidate.next().await {}
            anyhow::Ok(())
        });
        let (tx, mut events) = mpsc::unbounded_channel();
        let cancel = CancellationToken::new();
        let stream = Stream {
            config: QfexDataClientConfig {
                url_ws,
                rotation_secs: Some(1),
                ..Default::default()
            },
            instruments: HashMap::from([("US500-USD".to_owned(), spec)]),
            sender: EventSender::from(tx),
            cancel: cancel.clone(),
        };
        let (_demand, rx) = watch::channel(Demand::from([(
            (Channel::Trades, spec.id),
            Want::stream(0),
        )]));
        let task = tokio::spawn(stream.connect_and_run(rx).await?);
        for expected in ["overlap", "replacement-only"] {
            let Some(DataEvent::Data(Data::Trade(tick))) =
                timeout(Duration::from_secs(5), events.recv()).await?
            else {
                anyhow::bail!("missing trade {expected}");
            };
            assert_eq!(tick.trade_id.as_str(), expected);
        }
        cancel.cancel();
        task.await?;
        server.await??;
        Ok(())
    }

    #[tokio::test]
    async fn misfit_payload_is_quarantined_on_the_same_socket() -> anyhow::Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let url_ws = format!("ws://{}", listener.local_addr()?);
        let spec = TickSpec {
            id: crate::instrument_id("INTC-USD")?,
            tick: "0.01".parse().map_err(anyhow::Error::msg)?,
            lot: "0.01".parse().map_err(anyhow::Error::msg)?,
        };
        let trade = |seq, id, size| {
            Message::text(
                json!({"sequence":seq,"type":"trade","trade_id":id,
            "symbol":"INTC-USD","time":"2026-11-28T00:00:00Z","size":size,"price":"35.10",
            "side":"BUY","execution_type":"NEW"})
                .to_string(),
            )
        };
        let server = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await?;
            let mut socket = accept_async(tcp).await?;
            socket.next().await.context("missing subscribe")??;
            socket
                .send(Message::text(
                    r#"{"type":"subscribed","channels":["trade"],"symbols":["INTC-USD"]}"#,
                ))
                .await?;
            for seq in 1..=32 {
                socket.send(trade(seq, "off-lot", "20.872")).await?;
            }
            socket.send(trade(33, "valid", "20.87")).await?;
            while let Some(Ok(_)) = socket.next().await {}
            anyhow::Ok(())
        });
        let (tx, mut events) = mpsc::unbounded_channel();
        let cancel = CancellationToken::new();
        let stream = Stream {
            config: QfexDataClientConfig {
                url_ws,
                ..Default::default()
            },
            instruments: HashMap::from([("INTC-USD".to_owned(), spec)]),
            sender: EventSender::from(tx),
            cancel: cancel.clone(),
        };
        let (_demand, rx) = watch::channel(Demand::from([(
            (Channel::Trades, spec.id),
            Want::stream(0),
        )]));
        let rejected = stream.config.quarantined.clone();
        let mut health = SubscriptionHealth::default();
        let bad = r#"{"type":"trade","sequence":1,"symbol":"INTC-USD"}"#;
        assert!(
            stream
                .frame(
                    bad,
                    &rx.borrow(),
                    &mut None,
                    &mut health,
                    Source::Replacement
                )
                .is_err()
        );
        assert_eq!(rejected.count(), 0);
        let task = tokio::spawn(stream.connect_and_run(rx).await?);
        let Some(DataEvent::Data(Data::Trade(tick))) =
            timeout(Duration::from_secs(5), events.recv()).await?
        else {
            anyhow::bail!("missing valid trade after quarantined one");
        };
        assert_eq!(tick.trade_id.as_str(), "valid");
        assert_eq!(rejected.count(), 32);
        cancel.cancel();
        task.await?;
        server.await??;
        Ok(())
    }

    #[tokio::test]
    async fn unchanged_books_are_silent_and_gap_resubscribes_with_a_snapshot() -> anyhow::Result<()>
    {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let url_ws = format!("ws://{}", listener.local_addr()?);
        let spec = TickSpec {
            id: crate::instrument_id("AAPL-USD")?,
            tick: "0.01".parse().map_err(anyhow::Error::msg)?,
            lot: "0.001".parse().map_err(anyhow::Error::msg)?,
        };
        let server = tokio::spawn(async move {
            for sequences in [&[1, 2, 3, 5][..], &[1][..]] {
                let (tcp, _) = listener.accept().await?;
                let mut socket = accept_async(tcp).await?;
                let sub = socket.next().await.context("missing subscription")??;
                let cmd: serde_json::Value = serde_json::from_str(sub.to_text()?)?;
                assert_eq!(
                    cmd,
                    json!({"type":"subscribe","channels":["level2"],"symbols":["AAPL-USD"]})
                );
                for &seq in sequences {
                    let bid = if seq == 3 { "3" } else { "2" };
                    let msg = json!({"type":"level2","symbol":"AAPL-USD","time":"2026-11-28T00:00:00Z","sequence":seq,"bid":[["10",bid]],"ask":[["11","1"]]});
                    socket.send(Message::text(msg.to_string())).await?;
                }
                if sequences.len() > 1 {
                    while let Some(Ok(message)) = socket.next().await {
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
        let stream = Stream {
            config: QfexDataClientConfig {
                url_ws,
                ..Default::default()
            },
            instruments: HashMap::from([("AAPL-USD".to_owned(), spec)]),
            sender: EventSender::from(tx),
            cancel: cancel.clone(),
        };
        let (_demand, rx) = watch::channel(Demand::from([(
            (Channel::Depth, spec.id),
            Want::depth(20, 0),
        )]));
        let task = tokio::spawn(stream.connect_and_run(rx).await?);
        for (expected_sequence, action) in [
            (1, BookAction::Clear),
            (3, BookAction::Update),
            (4, BookAction::Clear),
        ] {
            let event = timeout(Duration::from_secs(5), events.recv())
                .await?
                .context("missing book")?;
            let DataEvent::Data(Data::BookDeltas(book)) = event else {
                anyhow::bail!("unexpected data")
            };
            assert_eq!(book.sequence, expected_sequence);
            assert_eq!(book.deltas.first().context("empty batch")?.action, action);
        }
        cancel.cancel();
        task.await?;
        server.await??;
        Ok(())
    }
}
