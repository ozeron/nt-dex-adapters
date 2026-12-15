//! Read-only qualification of the Mosaiq execution client against one account.
//!
//! `production_read_only` is ignored by default. It reads exactly two environment variables,
//! `MOSAIQ_READ_ONLY_API_KEY` and `MOSAIQ_USER`, and never falls back to a trading key or looks
//! for one elsewhere. Use a dedicated read-only key. The smoke test exercises
//! route discovery, private REST reconciliation and the user socket snapshots.
//! It reports counts and error stages, without printing account data.
//!
//! The loopback server checks the request list, credentials and account binding.
//! No exchange endpoint, trading-only rate limits or paid feeds are needed.

use std::{
    cell::RefCell,
    rc::Rc,
    str::FromStr,
    sync::{Arc, Mutex},
    time::Duration,
};

use anyhow::{Context, Result, anyhow, bail, ensure};
use futures_util::{SinkExt, StreamExt};
use nautilus_common::{
    cache::Cache,
    clock::VirtualClock,
    factories::ExecutionClientFactory,
    live::runner::replace_exec_event_sender,
    messages::{
        ExecutionEvent,
        execution::{
            GenerateFillReports, GenerateOrderStatusReports, GeneratePositionStatusReports,
        },
    },
};
use nautilus_core::{UUID4, UnixNanos};
use nautilus_model::{
    identifiers::{AccountId, InstrumentId, TraderId},
    types::{Currency, fixed::FIXED_PRECISION},
};
use rust_decimal::Decimal;
use serde_json::{Value, json};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::mpsc,
    time::timeout,
};
use tokio_tungstenite::{WebSocketStream, accept_async, tungstenite::Message};

use crate::{
    MosaiqExecutionClientConfig, MosaiqExecutionClientFactory, Route,
    http::{ApiError, Http},
    reconcile::now,
};

const PRODUCTION: &str = "https://production.mosaiq.0d.finance";
const KEY_ENV: &str = "MOSAIQ_READ_ONLY_API_KEY";
const USER_ENV: &str = "MOSAIQ_USER";
const LIMIT: Duration = Duration::from_secs(90);
const HTTP_TIMEOUT: Duration = Duration::from_secs(10);
const FILL_WINDOW_NS: u64 = 86_400_000_000_000;

#[derive(Debug, Default, PartialEq, Eq)]
struct Summary {
    hyperliquid_routes: usize,
    lighter_routes: usize,
    skipped_markets: usize,
    positions: usize,
    open_orders: usize,
    recent_fills: usize,
    stream_reports: usize,
    account_states: usize,
}

fn credentials(var: impl Fn(&str) -> Option<String>) -> Result<(String, String)> {
    let get = |name: &str| {
        var(name)
            .filter(|v| !v.trim().is_empty())
            .with_context(|| format!("set {name}; no other key is used"))
    };
    Ok((get(KEY_ENV)?, get(USER_ENV)?))
}

fn redact(stage: &str, error: &anyhow::Error) -> anyhow::Error {
    error
        .chain()
        .find_map(|e| e.downcast_ref::<ApiError>())
        .map_or_else(
            || anyhow!("{stage} failed; details withheld"),
            |api| anyhow!("{stage} failed: HTTP {}", api.status),
        )
}

async fn stage<T>(name: &str, job: impl Future<Output = Result<T>>) -> Result<T> {
    job.await.map_err(|e| redact(name, &e))
}

fn decimals(constraints: &Value, places: &str, step: &str) -> Option<u8> {
    let places = u8::try_from(constraints.get(places)?.as_u64()?)
        .ok()
        .filter(|p| *p <= FIXED_PRECISION)?;
    let step = match constraints.get(step) {
        None => return Some(places),
        Some(Value::String(s)) => Decimal::from_str(s).ok()?,
        Some(Value::Number(n)) => Decimal::from_str(&n.to_string()).ok()?,
        Some(_) => return None,
    }
    .normalize();
    (step > Decimal::ZERO && step.scale() <= u32::from(places)).then_some(places)
}

fn route(asset: &str, market: &Value) -> Option<Route> {
    let text = |key: &str| market.get(key).and_then(Value::as_str);
    let venue = text("venue")?;
    let symbol = text("venueSymbol")?;
    let suffix = match venue {
        "hyperliquid" => "-USD-PERP",
        "lighter" => "-PERP",
        _ => return None,
    };
    let native = !symbol.is_empty()
        && symbol.len() <= 24
        && symbol.bytes().all(|b| b.is_ascii_alphanumeric());
    if !native
        || asset.trim().is_empty()
        || text("instrumentType") != Some("perp")
        || !matches!(text("status"), Some("active" | "reduce_only" | "post_only"))
        || !matches!(
            market.pointer("/lifecycle/state").and_then(Value::as_str),
            Some("trading" | "reduce_only")
        )
    {
        return None;
    }
    let constraints = market.get("constraints")?;
    let price_precision = decimals(constraints, "priceDecimals", "tickSize")?;
    let size_precision = decimals(constraints, "sizeDecimals", "sizeIncrement")?;
    let id = format!("{symbol}{suffix}.{}", venue.to_ascii_uppercase());
    Some(Route {
        instrument_id: InstrumentId::from_str(&id).ok()?,
        venue: venue.to_owned(),
        asset: asset.to_owned(),
        venue_symbol: symbol.to_owned(),
        price_precision,
        size_precision,
    })
}

fn discover(state: &Value) -> Result<(Vec<Route>, usize)> {
    let universe = state
        .pointer("/assetData/universe")
        .and_then(Value::as_array)
        .context("clearinghouseState without assetData.universe")?;
    let mut routes: Vec<Route> = Vec::new();
    let mut skipped = 0_usize;
    for asset in universe {
        let name = asset
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let markets = asset.get("venues").and_then(Value::as_array);
        for market in markets.map_or(&[][..], Vec::as_slice) {
            match route(name, market) {
                Some(r)
                    if !routes.iter().any(|s| {
                        s.venue == r.venue
                            && (s.asset == r.asset || s.venue_symbol == r.venue_symbol)
                    }) =>
                {
                    routes.push(r);
                }
                _ => skipped = skipped.saturating_add(1),
            }
        }
    }
    ensure!(!routes.is_empty(), "no supported active core perps");
    Ok((routes, skipped))
}

async fn check(base: &str, key: String, user: String) -> Result<Summary> {
    let http =
        Http::new(base, &key, &user, HTTP_TIMEOUT).map_err(|e| redact("configuration", &e))?;
    let state = stage("clearinghouseState", http.state()).await?;
    let (routes, skipped_markets) = discover(&state).map_err(|e| redact("route discovery", &e))?;
    let lighter_routes = routes.iter().filter(|r| r.venue == "lighter").count();
    let mut summary = Summary {
        hyperliquid_routes: routes.len().saturating_sub(lighter_routes),
        lighter_routes,
        skipped_markets,
        ..Summary::default()
    };

    let mut config =
        MosaiqExecutionClientConfig::new(AccountId::from("MOSAIQ-READONLY"), user, key, routes);
    config.base = base.to_owned();
    config.timeout = HTTP_TIMEOUT;
    ensure!(
        !config.writes_enabled,
        "read-only check must not enable writes"
    );

    let (tx, mut rx) = mpsc::unbounded_channel();
    replace_exec_event_sender(tx);
    let mut client = MosaiqExecutionClientFactory
        .create(
            TraderId::from("READONLY-001"),
            "MOSAIQ",
            &config,
            Rc::new(RefCell::new(Cache::default())).into(),
            Rc::new(RefCell::new(VirtualClock::new())),
        )
        .map_err(|e| redact("client", &e))?;
    client.start().map_err(|e| redact("client", &e))?;

    let at = now();
    let positions =
        GeneratePositionStatusReports::new(UUID4::new(), at, None, None, None, None, None);
    summary.positions = stage(
        "positions",
        client.generate_position_status_reports(&positions),
    )
    .await?
    .len();
    let orders =
        GenerateOrderStatusReports::new(UUID4::new(), at, true, None, None, None, None, None);
    summary.open_orders = stage("open orders", client.generate_order_status_reports(&orders))
        .await?
        .len();
    let start = UnixNanos::from(at.as_u64().saturating_sub(FILL_WINDOW_NS));
    let fills = GenerateFillReports::new(
        UUID4::new(),
        at,
        None,
        None,
        Some(start),
        Some(at),
        None,
        None,
    );
    summary.recent_fills = stage("recent fills", client.generate_fill_reports(fills))
        .await?
        .len();

    let connected = stage("user websocket", client.connect()).await;
    let connected_ok = client.is_connected();
    let disconnected = stage("disconnect", client.disconnect()).await;
    connected?;
    disconnected?;
    ensure!(connected_ok, "user websocket session ended during startup");

    while let Ok(event) = rx.try_recv() {
        match event {
            ExecutionEvent::Account(account) => {
                let usdc = account.balances.first().map(|b| b.currency);
                ensure!(
                    account.is_reported
                        && account.balances.len() == 1
                        && usdc == Some(Currency::USDC())
                        && account.margins.len() == 1,
                    "account state without one USDC balance and one margin entry"
                );
                summary.account_states = summary.account_states.saturating_add(1);
            }
            ExecutionEvent::Report(_) => {
                summary.stream_reports = summary.stream_reports.saturating_add(1);
            }
            _ => bail!("unexpected order event from a read-only session"),
        }
    }
    ensure!(
        summary.account_states > 0,
        "user websocket sent no account state"
    );
    Ok(summary)
}

#[tokio::test]
#[ignore = "reads the production Mosaiq account of MOSAIQ_USER with MOSAIQ_READ_ONLY_API_KEY"]
async fn production_read_only() -> Result<()> {
    let (key, user) = credentials(|name| std::env::var(name).ok())?;
    let summary = timeout(LIMIT, check(PRODUCTION, key, user))
        .await
        .map_err(|_| anyhow!("production read-only check timed out"))??;
    println!("{summary:?}");
    Ok(())
}

const KEY: &str = "fake-read-only-key";
const USER: &str = "0x00000000000000000000000000000000000000a1";
const OTHER: &str = "0x00000000000000000000000000000000000000b2";

#[derive(Clone, Debug)]
struct Fake {
    rest_user: &'static str,
    ws_user: &'static str,
    unauthorized: bool,
    log: Arc<Mutex<Vec<String>>>,
}

impl Fake {
    fn new(rest_user: &'static str, ws_user: &'static str) -> Self {
        Self {
            rest_user,
            ws_user,
            unauthorized: false,
            log: Arc::default(),
        }
    }

    fn record(&self, entry: String) {
        if let Ok(mut log) = self.log.lock() {
            log.push(entry);
        }
    }

    fn requests(&self) -> Vec<String> {
        self.log.lock().map(|l| l.clone()).unwrap_or_default()
    }

    async fn serve(&self) -> Result<String> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let base = format!("http://{}", listener.local_addr()?);
        let fake = self.clone();
        tokio::spawn(async move {
            while let Ok((tcp, _)) = listener.accept().await {
                let fake = fake.clone();
                tokio::spawn(async move { fake.handle(tcp).await });
            }
        });
        Ok(base)
    }

    async fn handle(&self, mut tcp: TcpStream) -> Result<()> {
        let mut buf = [0_u8; 8192];
        let (head, len) = loop {
            let n = tcp.peek(&mut buf).await?;
            ensure!(n > 0 && n < buf.len(), "bad request head");
            let head = String::from_utf8_lossy(&buf[..n]).into_owned();
            if head.contains("\r\n\r\n") {
                break (head, n);
            }
            tokio::task::yield_now().await;
        };
        let line = head.lines().next().unwrap_or_default().to_owned();
        let bearer = head
            .to_ascii_lowercase()
            .contains(&format!("authorization: bearer {KEY}"));
        self.record(format!("{line} bearer={bearer}"));
        let target = line.split(' ').nth(1).unwrap_or_default().to_owned();
        if target == "/v1/ws" {
            return self.stream(accept_async(tcp).await?).await;
        }
        tcp.read_exact(&mut buf[..len]).await?;
        let (status, body) = self.rest(&target);
        let body = body.to_string();
        let reply = format!(
            "HTTP/1.1 {status} X\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
            body.len()
        );
        tcp.write_all(reply.as_bytes()).await?;
        tcp.shutdown().await?;
        Ok(())
    }

    fn rest(&self, target: &str) -> (u16, Value) {
        let ok = |data: Value| {
            (
                200,
                json!({"status": "ok", "data": data, "server_time_ms": 1}),
            )
        };
        let user = self.rest_user;
        let (path, query) = target.split_once('?').unwrap_or((target, ""));
        match path {
            "/v1/clearinghouseState" if self.unauthorized => (
                401,
                json!({"status": "error", "data": {"code": "unauthorized", "detail": "unauthorized", "msg": format!("{KEY} {USER}")}}),
            ),
            "/v1/clearinghouseState" => ok(state(user)),
            "/v1/openOrders" => ok(json!({
                "user": user, "openOrders": [resting()], "nextCursor": null, "hasMore": false
            })),
            "/v1/userFills" => {
                let end = url::form_urlencoded::parse(query.as_bytes())
                    .find(|(k, _)| k == "endTime")
                    .and_then(|(_, v)| v.parse::<u64>().ok())
                    .unwrap_or_default();
                ok(json!({"user": user, "userFills": [{
                    "fillId": "f1", "orderId": "o-2", "a": "BTC", "venue": "hyperliquid", "b": "sell",
                    "size": "0.001", "price": "65000", "liquidityRole": "taker",
                    "fees": {"exchange": "0.02", "mosaiq": "0.01"}, "createdAtMs": end
                }], "nextCursor": null, "hasMore": false}))
            }
            _ => (
                403,
                json!({"status": "error", "data": {"code": "forbidden", "detail": "read_only_api_key"}}),
            ),
        }
    }

    async fn stream(&self, mut ws: WebSocketStream<TcpStream>) -> Result<()> {
        for _ in 0..3 {
            let msg = ws.next().await.context("closed before subscribe")??;
            let frame: Value = serde_json::from_slice(&msg.into_data())?;
            let topic = frame
                .pointer("/subscription/type")
                .and_then(Value::as_str)
                .unwrap_or_default();
            let user = frame.pointer("/subscription/user").and_then(Value::as_str);
            self.record(format!("subscribe {topic} own={}", user == Some(USER)));
        }
        let user = self.ws_user;
        let mut frames = vec![
            json!({"status": "ok", "topic": "orderUpdates", "data": {"type": "snapshot", "user": user, "orderUpdates": [resting()]}}),
            json!({"status": "ok", "topic": "userFills", "data": {"type": "snapshot", "user": user, "userFills": []}}),
        ];
        let snapshot = state(user);
        for chunk in ["assetData", "venueData", "marketData", "userData"] {
            let mut data = snapshot.get(chunk).cloned().unwrap_or_default();
            if let Some(object) = data.as_object_mut() {
                object.insert("type".into(), json!(chunk));
                object.insert("messageType".into(), json!("snapshot"));
            }
            frames.push(json!({"status": "ok", "topic": "clearinghouseState", "data": data, "server_time_ms": 1_780_000_000_000_u64}));
        }
        for frame in frames {
            ws.send(Message::text(frame.to_string())).await?;
        }
        while let Some(Ok(_)) = ws.next().await {}
        Ok(())
    }
}

fn market(venue: &str, symbol: &str, state: &str, price_decimals: u8, tick: &str) -> Value {
    json!({
        "venue": venue, "venueSymbol": symbol, "instrumentType": "perp", "status": "active",
        "lifecycle": {"state": state, "listing": 1},
        "constraints": {"sizeDecimals": 5, "sizeIncrement": "0.00001", "priceDecimals": price_decimals, "tickSize": tick}
    })
}

fn state(user: &str) -> Value {
    json!({
        "assetData": {"universe": [
            {"name": "BTC", "venues": [
                market("hyperliquid", "BTC", "trading", 1, "0.1"),
                market("lighter", "BTC", "trading", 1, "0.1"),
            ]},
            {"name": "xyz:TSLA", "venues": [market("hyperliquid", "xyz:TSLA", "trading", 2, "0.01")]},
            {"name": "ETH", "venues": [market("lighter", "ETH", "halted", 2, "0.01")]},
            {"name": "DOGE", "venues": [market("lighter", "DOGE", "trading", 6, "0.0000001")]},
        ]},
        "venueData": {"meta": {"venues": [{"venue": "hyperliquid", "status": "online"}, {"venue": "lighter", "status": "online"}]}},
        "marketData": {"marketCtxs": []},
        "userData": {
            "user": user,
            "positions": [{"coin": "BTC", "venue": "lighter", "entryPx": "64000.5", "szi": "0.01"}],
            "marginSummary": {"totalCashUsdc": 1000, "initialMarginUsed": 6.4, "maintenanceMarginUsed": 3.2},
            "withdrawableUsdc": "990",
            "liquidation": null
        }
    })
}

fn resting() -> Value {
    json!({
        "orderId": "o-1", "cloid": "0x00000000000000000000000000000002", "a": "BTC", "venue": "lighter",
        "b": "buy", "orderKind": "limit", "status": "open", "size": "0.01", "filledSize": "0",
        "p": "60000", "tif": "Alo", "createdAtMs": 1_780_000_000_000_u64, "updatedAtMs": 1_780_000_000_100_u64
    })
}

async fn run(fake: &Fake) -> Result<Summary> {
    let base = fake.serve().await?;
    timeout(
        Duration::from_secs(8),
        check(&base, KEY.into(), USER.into()),
    )
    .await
    .map_err(|_| anyhow!("loopback check timed out"))?
}

fn assert_read_only(requests: &[String]) {
    assert!(
        requests.iter().all(|r| !r.contains("bearer=false")),
        "{requests:?}"
    );
    assert!(
        requests
            .iter()
            .all(|r| (r.starts_with("GET ") || r.starts_with("subscribe "))
                && !r.contains("exchange")
                && !r.contains("rateLimits")
                && !r.contains("user=")
                && !r.contains("own=false")),
        "{requests:?}"
    );
}

fn assert_redacted(error: &anyhow::Error) {
    let text = format!("{error:#} {error:?}");
    for secret in [KEY, USER, OTHER] {
        assert!(!text.contains(secret), "{text}");
    }
}

#[tokio::test]
async fn loopback_read_only_path() -> Result<()> {
    let fake = Fake::new(USER, USER);
    let summary = run(&fake).await?;
    assert_eq!(
        summary,
        Summary {
            hyperliquid_routes: 1,
            lighter_routes: 1,
            skipped_markets: 3,
            positions: 1,
            open_orders: 1,
            recent_fills: 1,
            stream_reports: 1,
            account_states: 1,
        }
    );
    let requests = fake.requests();
    assert_read_only(&requests);
    let mut paths: Vec<&str> = requests
        .iter()
        .filter_map(|r| r.split(['?', ' ']).nth(1))
        .collect();
    paths.sort_unstable();
    assert_eq!(
        paths,
        [
            "/v1/clearinghouseState",
            "/v1/clearinghouseState",
            "/v1/openOrders",
            "/v1/userFills",
            "/v1/ws",
            "clearinghouseState",
            "orderUpdates",
            "userFills",
        ]
    );
    Ok(())
}

#[tokio::test]
async fn loopback_rejects_another_account() -> Result<()> {
    let fake = Fake::new(OTHER, USER);
    let error = run(&fake)
        .await
        .err()
        .context("expected identity failure")?;
    assert_eq!(
        error.to_string(),
        "clearinghouseState failed; details withheld"
    );
    assert_redacted(&error);
    assert_eq!(fake.requests().len(), 1);

    let fake = Fake::new(USER, OTHER);
    let error = run(&fake)
        .await
        .err()
        .context("expected stream identity failure")?;
    assert_eq!(error.to_string(), "user websocket failed; details withheld");
    assert_redacted(&error);
    let requests = fake.requests();
    assert_read_only(&requests);
    assert_eq!(
        requests.iter().filter(|r| r.contains(" /v1/ws ")).count(),
        1
    );
    Ok(())
}

#[tokio::test]
async fn loopback_refusal_keeps_status_only() -> Result<()> {
    let mut fake = Fake::new(USER, USER);
    fake.unauthorized = true;
    let error = run(&fake).await.err().context("expected refusal")?;
    assert!(error.to_string().contains("HTTP 401"));
    assert_redacted(&error);
    assert_eq!(fake.requests().len(), 1);
    Ok(())
}

#[test]
fn credentials_never_fall_back() {
    let trading = |name: &str| {
        matches!(name, "MOSAIQ_API_KEY" | "MOSAIQ_TRADING_API_KEY" | USER_ENV)
            .then(|| "trading-key".to_owned())
    };
    let error = credentials(trading).err().map(|e| e.to_string());
    assert!(error.is_some_and(|e| e.contains(KEY_ENV) && !e.contains("trading-key")));
    assert!(credentials(|name| (name == KEY_ENV).then(|| KEY.to_owned())).is_err());
    let both = |name: &str| match name {
        KEY_ENV => Some(KEY.to_owned()),
        USER_ENV => Some(USER.to_owned()),
        _ => None,
    };
    assert!(credentials(both).is_ok_and(|(k, u)| k == KEY && u == USER));
}
