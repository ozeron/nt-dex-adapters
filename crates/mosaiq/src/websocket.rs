//! One task owns both private sockets. A transport failure ends the session.
//! Answers acknowledge handoff only. Never replay a possibly sent command.
//! Retain the original client identity until authoritative private evidence.
//! RC9 defers a partial cancellation if fills are missing. Reapply the terminal
//! report with late fills from the independent private fill stream.

use std::{
    collections::{HashMap, HashSet, VecDeque},
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::{Context, anyhow, bail, ensure};
use futures_util::{SinkExt, StreamExt};
use nautilus_common::messages::ExecutionReport;
use nautilus_core::{UUID4, UnixNanos};
use nautilus_model::{
    enums::OrderStatus,
    identifiers::{TradeId, VenueOrderId},
    orders::{Order, OrderAny},
    reports::OrderStatusReport,
    types::{Price, Quantity},
};
use serde_json::{Value, json};
use tokio::{
    net::TcpStream,
    sync::mpsc,
    time::{interval, timeout},
};
use tokio_tungstenite::{
    Connector, MaybeTlsStream, WebSocketStream, connect_async_tls_with_config,
    tungstenite::{
        Message,
        client::IntoClientRequest,
        http::{HeaderValue, header::AUTHORIZATION},
    },
};

use crate::{
    MosaiqExecutionClientConfig,
    http::Budget,
    orders,
    reconcile::{Broker, now},
};

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;
const TOPICS: [&str; 3] = ["orderUpdates", "userFills", "clearinghouseState"];
const CHUNKS: [&str; 4] = ["assetData", "venueData", "marketData", "userData"];
const MAX_IDLE: Duration = Duration::from_secs(30);

#[derive(Debug, Clone, Copy)]
pub(crate) enum Action {
    Place,
    Modify(Option<Quantity>, Option<Price>, UUID4),
    Cancel(UUID4),
}

#[derive(Debug)]
pub(crate) struct Command {
    pub order: OrderAny,
    pub action: Action,
    pub queued: Instant,
}

impl Command {
    pub(crate) fn deny(&self, b: &Broker, why: &str) {
        let o = &self.order;
        match self.action {
            Action::Place => b.events.emit_order_denied(o, why),
            Action::Modify(_, _, id) => b.events.emit_order_modify_denied(o, why, now(), Some(id)),
            Action::Cancel(id) => b.events.emit_order_cancel_denied(o, why, now(), Some(id)),
        }
    }

    fn reject(&self, b: &Broker, why: &str) {
        let o = &self.order;
        match self.action {
            Action::Place => b
                .events
                .emit_order_rejected(o, why, now(), why.contains("post_only")),
            Action::Modify(_, _, id) => {
                b.events
                    .emit_order_modify_rejected(o, o.venue_order_id(), why, now(), Some(id));
            }
            Action::Cancel(id) => {
                b.events
                    .emit_order_cancel_rejected(o, o.venue_order_id(), why, now(), Some(id));
            }
        }
    }

    fn item(&self, b: &Broker, state: &Value, key: &str) -> anyhow::Result<(&'static str, Value)> {
        let o = &self.order;
        let route = b.config.route(o.instrument_id())?;
        if !matches!(self.action, Action::Place) {
            b.check_known(key, o)?;
        }
        match self.action {
            Action::Place => Ok((
                "place",
                orders::place(route, state, o, key, b.config.market_slippage)?,
            )),
            Action::Modify(q, p, _) => Ok(("modify", orders::modify(route, state, o, key, q, p)?)),
            Action::Cancel(_) => Ok(("cancel", orders::cancel(route, key)?)),
        }
    }
}

async fn socket(config: &MosaiqExecutionClientConfig, path: &str) -> anyhow::Result<Socket> {
    let url = format!("{}{path}", config.base.replacen("http", "ws", 1));
    let mut request = url.into_client_request()?;
    let mut auth = HeaderValue::from_str(&format!("Bearer {}", config.token))
        .map_err(|_| anyhow!("invalid credential"))?;
    auth.set_sensitive(true);
    request.headers_mut().insert(AUTHORIZATION, auth);
    let provider = rustls::crypto::CryptoProvider::get_default()
        .cloned()
        .unwrap_or_else(|| Arc::new(rustls::crypto::ring::default_provider()));
    let roots = rustls::RootCertStore::from_iter(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    let tls = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()?
        .with_root_certificates(roots)
        .with_no_client_auth();
    let (ws, _) =
        connect_async_tls_with_config(request, None, true, Some(Connector::Rustls(Arc::new(tls))))
            .await
            .map_err(|_| anyhow!("Mosaiq websocket upgrade failed on {path}"))?;
    Ok(ws)
}

async fn read(ws: &mut Socket) -> anyhow::Result<Option<Value>> {
    let msg = ws.next().await.context("socket ended")??;
    match msg {
        Message::Text(_) | Message::Binary(_) => {
            Ok(Some(serde_json::from_slice(&msg.into_data())?))
        }
        Message::Ping(_) => {
            ws.flush().await?;
            Ok(None)
        }
        Message::Pong(_) => Ok(None),
        _ => bail!("Mosaiq websocket closed"),
    }
}

#[derive(Default)]
struct Stream {
    state: Value,
    snapshots: HashSet<String>,
    trades: HashSet<TradeId>,
    recent: VecDeque<TradeId>,
    canceled: HashMap<VenueOrderId, OrderStatusReport>,
    recent_cancels: VecDeque<VenueOrderId>,
}

impl Stream {
    fn on_message(&mut self, b: &Broker, mut msg: Value) -> anyhow::Result<()> {
        ensure!(
            msg.get("status").and_then(Value::as_str) == Some("ok"),
            "Mosaiq private stream error"
        );
        let topic = msg
            .get("topic")
            .and_then(Value::as_str)
            .context("missing topic")?
            .to_owned();
        let data = msg.get_mut("data").context("missing payload")?.take();
        let kind = data
            .get("type")
            .and_then(Value::as_str)
            .context("missing type")?;
        if topic != "clearinghouseState" || kind == "userData" {
            ensure!(
                data.get("user")
                    .and_then(Value::as_str)
                    .is_some_and(|s| s.eq_ignore_ascii_case(&b.config.user)),
                "wrong private stream account"
            );
        }
        let (key, mode) = if topic == "clearinghouseState" {
            ensure!(CHUNKS.contains(&kind), "unknown clearinghouse chunk");
            (
                kind,
                data.get("messageType")
                    .and_then(Value::as_str)
                    .context("missing message type")?,
            )
        } else {
            ensure!(
                matches!(topic.as_str(), "userFills" | "orderUpdates"),
                "unexpected user topic"
            );
            (topic.as_str(), kind)
        };
        match mode {
            "snapshot" => {
                self.snapshots.insert(key.to_owned());
            }
            "update" => ensure!(self.snapshots.contains(key), "update before snapshot"),
            _ => bail!("invalid stream mode"),
        }
        if topic == "clearinghouseState" {
            if kind == "userData" {
                let ms = msg
                    .get("server_time_ms")
                    .and_then(Value::as_u64)
                    .context("missing account timestamp")?;
                let ts = UnixNanos::from(ms.checked_mul(1_000_000).context("invalid timestamp")?);
                for position in data
                    .get("positions")
                    .and_then(Value::as_array)
                    .context("missing positions")?
                {
                    b.config.resolve(position)?;
                }
                b.account(&data, ts)?;
            }
            let name = kind.to_string();
            self.state
                .as_object_mut()
                .context("missing state")?
                .insert(name, data);
        } else {
            for row in data
                .get(&topic)
                .and_then(Value::as_array)
                .context("missing topic rows")?
            {
                self.on_row(b, &topic, row)?;
            }
        }
        Ok(())
    }

    fn on_row(&mut self, b: &Broker, topic: &str, row: &Value) -> anyhow::Result<()> {
        let event = if topic == "orderUpdates" {
            let Some(report) = b.order(row.clone())? else {
                return Ok(());
            };
            if report.order_status == OrderStatus::Submitted {
                return Ok(());
            }
            if report.order_status.is_closed()
                && let Some(key) = row.get("cloid").and_then(Value::as_str)
            {
                b.finish(key)?;
            }
            if report.order_status == OrderStatus::Canceled && report.filled_qty.is_positive() {
                let key = report.venue_order_id;
                if self.canceled.insert(key, report.clone()).is_none() {
                    self.recent_cancels.push_back(key);
                    if self.recent_cancels.len() > 4096
                        && let Some(old) = self.recent_cancels.pop_front()
                    {
                        self.canceled.remove(&old);
                    }
                }
            }
            ExecutionReport::Order(Box::new(report))
        } else {
            let report = b.fill(row)?;
            let id = report.trade_id;
            if !self.trades.insert(id) {
                return Ok(());
            }
            self.recent.push_back(id);
            if self.recent.len() > 8192
                && let Some(old) = self.recent.pop_front()
            {
                self.trades.remove(&old);
            }
            if let Some(cancel) = self.canceled.get(&report.venue_order_id) {
                ensure!(
                    cancel.instrument_id == report.instrument_id
                        && cancel.client_order_id == report.client_order_id,
                    "fill does not match cancellation"
                );
                ExecutionReport::OrderWithFills(Box::new(cancel.clone()), vec![report])
            } else {
                ExecutionReport::Fill(Box::new(report))
            }
        };
        b.events.try_send_execution_report(event)
    }
}

pub(crate) struct Session {
    broker: Broker,
    stream: Stream,
    user: Socket,
    writer: Option<Socket>,
    budget: Option<Budget>,
    pending: HashMap<u64, Box<Command>>,
    seq: u64,
    cancel_only: bool,
}

impl Session {
    pub(crate) async fn open(broker: Broker) -> anyhow::Result<Self> {
        let c = &broker.config;
        let mut user = socket(c, "/v1/ws").await?;
        for topic in TOPICS {
            let frame = json!({"method":"subscribe","subscription":{"type":topic,"user":c.user}});
            user.send(Message::text(frame.to_string())).await?;
        }
        let mut stream = Stream {
            state: json!({}),
            ..Stream::default()
        };
        while stream.snapshots.len() < 6 {
            if let Some(msg) = read(&mut user).await? {
                stream.on_message(&broker, msg)?;
            }
        }
        let (writer, budget) = if c.writes_enabled {
            let (limit, remaining) = broker.http.limits().await?;
            let budget = Budget::new(limit, remaining, c.cancel_reserve, Instant::now())?;
            let writer = socket(c, "/v1/exchange/ws?nestedFormat=false").await?;
            (Some(writer), Some(budget))
        } else {
            (None, None)
        };
        Ok(Self {
            broker,
            user,
            writer,
            budget,
            stream,
            pending: HashMap::new(),
            seq: 0,
            cancel_only: false,
        })
    }

    fn prepare(&mut self, cmd: &Command) -> anyhow::Result<Message> {
        let b = &self.broker;
        ensure!(
            cmd.queued.elapsed() <= b.config.max_queue_age,
            "stale queued command"
        );
        let cancel = matches!(cmd.action, Action::Cancel(_));
        ensure!(
            self.pending
                .values()
                .filter(|v| matches!(v.action, Action::Cancel(_)) == cancel)
                .count()
                < 128,
            "Mosaiq in-flight limit"
        );
        ensure!(
            cancel || !self.cancel_only,
            "ambiguous write, reconcile before further placement"
        );
        let key = b.cloid(cmd.order.client_order_id());
        let (kind, item) = cmd.item(b, &self.stream.state, &key)?;
        let budget = self.budget.as_mut().context("writes disabled")?;
        budget.take(cancel, Instant::now())?;
        self.seq = self.seq.checked_add(1).context("frame id exhausted")?;
        if matches!(cmd.action, Action::Place) {
            b.remember(key, &cmd.order, false)?;
            b.events.try_emit_order_submitted(&cmd.order)?;
        }
        Ok(Message::text(
            json!({"id":self.seq,"request":{"type":kind,"orders":[item]}}).to_string(),
        ))
    }

    fn answer(&mut self, msg: &Value) -> anyhow::Result<()> {
        let id = msg
            .get("id")
            .and_then(Value::as_u64)
            .context("missing answer id")?;
        let cmd = self.pending.get(&id).context("unknown answer id")?;
        let status = msg.get("status").and_then(Value::as_str);
        let item = match status {
            Some("ok") => {
                let [item] = msg
                    .get("data")
                    .and_then(Value::as_array)
                    .context("missing items")?
                    .as_slice()
                else {
                    bail!("wrong answer length")
                };
                ensure!(
                    item.get("cloid").and_then(Value::as_str)
                        == Some(self.broker.cloid(cmd.order.client_order_id()).as_str()),
                    "wrong cloid in answer"
                );
                item
            }
            Some("error") => msg.get("data").context("missing error")?,
            _ => bail!("bad write envelope"),
        };
        if status == Some("ok") && item.get("status").and_then(Value::as_str) == Some("accepted") {
            let r = self.broker.config.route(cmd.order.instrument_id())?;
            ensure!(
                item.get("venue").and_then(Value::as_str) == Some(r.venue.as_str())
                    && item.get("orderId").is_some_and(Value::is_string),
                "wrong acceptance"
            );
        } else {
            ensure!(
                status == Some("error")
                    || item.get("status").and_then(Value::as_str) == Some("error"),
                "unknown item status"
            );
            let code = item
                .get("code")
                .and_then(Value::as_str)
                .context("missing error code")?;
            let detail = item
                .get("detail")
                .and_then(Value::as_str)
                .context("missing error detail")?;
            if code == "rate_limited"
                && let Some(ms) = item.get("retryAfterMs").and_then(Value::as_u64)
                && let Some(b) = &mut self.budget
            {
                b.throttle(Duration::from_millis(ms), Instant::now());
            }
            if item.get("maybeSent").is_some_and(|v| v != false)
                || matches!(code, "request_uncertain" | "duplicate_id")
            {
                self.cancel_only = true;
                log::error!("Mosaiq {code} on frame {id}, reconcile before further action");
            } else {
                if matches!(cmd.action, Action::Place) {
                    self.broker
                        .finish(&self.broker.cloid(cmd.order.client_order_id()))?;
                }
                cmd.reject(&self.broker, &format!("{code}/{detail}"));
            }
        }
        self.pending.remove(&id);
        Ok(())
    }

    pub(crate) async fn run(
        &mut self,
        rx: &mut mpsc::Receiver<Box<Command>>,
    ) -> anyhow::Result<()> {
        let mut tick = interval(Duration::from_secs(1));
        let mut user_at = Instant::now();
        let mut write_at = Instant::now();
        loop {
            tokio::select! {
                result = read(&mut self.user) => {
                    user_at = Instant::now();
                    if let Some(msg) = result? {
                        self.stream.on_message(&self.broker, msg)?;
                    }
                }
                result = async {
                    match &mut self.writer {
                        Some(ws) => read(ws).await,
                        None => std::future::pending().await,
                    }
                } => {
                    write_at = Instant::now();
                    if let Some(msg) = result? {
                        self.answer(&msg)?;
                    }
                }
                cmd = rx.recv() => {
                    let Some(cmd) = cmd else { return Ok(()) };
                    match self.prepare(&cmd) {
                        Ok(msg) => {
                            self.pending.insert(self.seq, cmd);
                            let writer = self.writer.as_mut().context("write socket unavailable")?;
                            timeout(self.broker.config.timeout, writer.send(msg)).await??;
                        }
                        Err(e) => cmd.deny(&self.broker, &e.to_string()),
                    }
                }
                _ = tick.tick() => {
                    ensure!(
                        user_at.elapsed() < MAX_IDLE && (self.writer.is_none() || write_at.elapsed() < MAX_IDLE),
                        "private websocket heartbeat lost"
                    );
                    ensure!(
                        self.pending.values().all(|c| c.queued.elapsed() < self.broker.config.timeout),
                        "missing write answer, reconciliation required"
                    );
                }
            }
        }
    }
}
