//! Exercise the real Nautilus factory, cache, event sender and both private
//! sockets against an account-scoped loopback broker with synthetic rows.

use std::{cell::RefCell, rc::Rc, time::Duration};

use anyhow::{Context, Result};
use futures_util::{SinkExt, StreamExt};
use nautilus_common::{
    cache::Cache,
    clock::VirtualClock,
    factories::ExecutionClientFactory,
    live::runner::replace_exec_event_sender,
    messages::{
        ExecutionEvent,
        execution::{CancelOrder, SubmitOrder, TradingCommand},
    },
};
use nautilus_core::UUID4;
use nautilus_execution::engine::ExecutionEngine;
use nautilus_model::{
    data::{QuoteTick, TradeTick},
    enums::{AggressorSide, OrderSide, OrderStatus, OrderType, TimeInForce},
    events::OrderEventAny,
    identifiers::{AccountId, ClientOrderId, InstrumentId, TradeId, Venue},
    instruments::{InstrumentAny, stubs::crypto_perpetual_ethusdt},
    orders::{Order, OrderAny, OrderTestBuilder},
    types::{Currency, Money, Price, Quantity},
};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    sync::mpsc,
    time::timeout,
};
use tokio_tungstenite::{WebSocketStream, accept_async, tungstenite::Message};

use crate::{
    MosaiqExecutionClientConfig, MosaiqExecutionClientFactory, Route,
    paper::{PaperConfig, PaperSession},
    reconcile::now,
};

const USER: &str = "0x0000000000000000000000000000000000000001";
type Socket = WebSocketStream<TcpStream>;

fn config() -> MosaiqExecutionClientConfig {
    MosaiqExecutionClientConfig::new(
        AccountId::from("MOSAIQ-001"),
        USER.into(),
        "loopback-test-only".into(),
        vec![Route {
            instrument_id: InstrumentId::from("BTC-PERP.LIGHTER"),
            venue: "lighter".into(),
            asset: "BTC".into(),
            venue_symbol: "BTC".into(),
            price_precision: 1,
            size_precision: 5,
        }],
    )
}

fn order(id: &str) -> OrderAny {
    OrderTestBuilder::new(OrderType::Limit)
        .instrument_id(InstrumentId::from("BTC-PERP.LIGHTER"))
        .client_order_id(ClientOrderId::from(id))
        .side(OrderSide::Buy)
        .quantity(Quantity::from("0.01000"))
        .price(Price::from("64000.0"))
        .time_in_force(TimeInForce::Gtc)
        .post_only(true)
        .build()
}

async fn send(ws: &mut Socket, v: Value) -> Result<()> {
    ws.send(Message::text(v.to_string())).await?;
    Ok(())
}

async fn receive(ws: &mut Socket) -> Result<Value> {
    let msg = ws.next().await.context("connection closed")??;
    Ok(serde_json::from_slice(&msg.into_data())?)
}

async fn accept(listener: &TcpListener, path: &str) -> Result<Socket> {
    let (tcp, _) = listener.accept().await?;
    let mut buf = [0; 4096];
    loop {
        let n = tcp.peek(&mut buf).await?;
        let req = std::str::from_utf8(buf.get(..n).context("out of range")?)?;
        if req.contains("\r\n\r\n") {
            assert!(req.starts_with(&format!("GET {path} HTTP")));
            assert!(
                req.to_ascii_lowercase()
                    .contains("authorization: bearer loopback-test-only")
            );
            break;
        }
        tokio::task::yield_now().await;
    }
    Ok(accept_async(tcp).await?)
}

async fn server(listener: &TcpListener) -> Result<(Socket, Socket)> {
    let mut user = accept(listener, "/v1/ws").await?;
    for topic in ["orderUpdates", "userFills", "clearinghouseState"] {
        assert_eq!(
            receive(&mut user).await?,
            json!({"method":"subscribe","subscription":{"type":topic,"user":USER}})
        );
        if topic != "clearinghouseState" {
            send(&mut user,json!({"status":"ok","topic":topic,"data":{"type":"snapshot","user":USER,(topic):[]}})).await?;
        }
    }
    for data in [
        json!({"type":"assetData","messageType":"snapshot","universe":[{"name":"BTC","venues":[{
            "venue":"lighter","venueSymbol":"BTC","instrumentType":"perp","status":"active","lifecycle":{"state":"trading"},
            "constraints":{"sizeDecimals":5,"priceDecimals":1,"tickSize":"0.1","sizeIncrement":"0.00001","supportsPostOnly":true,"minNotional":"10"}}]}]}),
        json!({"type":"venueData","messageType":"snapshot","meta":{"venues":[{"venue":"lighter","status":"online"}]}}),
        json!({"type":"marketData","messageType":"snapshot","marketCtxs":[]}),
        json!({"type":"userData","messageType":"snapshot","user":USER,"positions":[],"liquidation":null,
            "marginSummary":{"totalCashUsdc":1000,"initialMarginUsed":0,"maintenanceMarginUsed":0},"withdrawableUsdc":"1000",
            "quota":{"scope":"owner","requests":123,"byVenue":[]}}),
    ] {
        send(&mut user,json!({"status":"ok","topic":"clearinghouseState","data":data,"server_time_ms":1_780_000_000_000_u64})).await?;
    }
    let mut reader = BufReader::new(listener.accept().await?.0);
    let mut req = String::new();
    while !req.ends_with("\r\n\r\n") {
        anyhow::ensure!(reader.read_line(&mut req).await? > 0, "incomplete request");
    }
    assert!(req.starts_with("GET /v1/rateLimits "));
    let body =
        json!({"status":"ok","data":{"account":USER,"remaining":40,"limit":1200}}).to_string();
    let response = format!(
        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    reader.into_inner().write_all(response.as_bytes()).await?;
    let write = accept(listener, "/v1/exchange/ws?nestedFormat=false").await?;
    Ok((user, write))
}

async fn apply_report(
    engine: &mut ExecutionEngine,
    rx: &mut mpsc::UnboundedReceiver<ExecutionEvent>,
) -> Result<()> {
    let Some(ExecutionEvent::Report(report)) = rx.recv().await else {
        anyhow::bail!("missing report")
    };
    engine.reconcile_execution_report(&report);
    Ok(())
}

fn btc_instrument(o: &OrderAny) -> InstrumentAny {
    let mut instrument = crypto_perpetual_ethusdt();
    instrument.id = o.instrument_id();
    instrument.base_currency = Currency::BTC();
    instrument.quote_currency = Currency::USDC();
    instrument.settlement_currency = Currency::USDC();
    instrument.price_precision = 1;
    instrument.size_precision = 5;
    instrument.price_increment = Price::from("0.1");
    instrument.size_increment = Quantity::from("0.00001");
    InstrumentAny::CryptoPerpetual(instrument)
}

fn update(key: &Value, status: &str, qty: &str) -> Value {
    json!({"topic":"orderUpdates","status":"ok","data":{"type":"update","user":USER,"orderUpdates":[{
        "orderId":"venue-1","cloid":key,"venue":"lighter","a":"BTC","b":"buy","size":"0.01","price":"64000",
        "status":status,"filledSize":qty,"createdAtMs":1_780_000_000_000_u64,"updatedAtMs":1_780_000_000_020_u64,"reconciliationPending":false
    }]}})
}

async fn lifecycle() -> Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let mut c = config();
    c.writes_enabled = true;
    c.base = format!("http://{}", listener.local_addr()?);
    let cache = Rc::new(RefCell::new(Cache::default()));
    let (tx, mut rx) = mpsc::unbounded_channel();
    replace_exec_event_sender(tx);
    let o = order("O-1");
    let trader = o.trader_id();
    let mut client = MosaiqExecutionClientFactory.create(
        trader,
        "MOSAIQ",
        &c,
        cache.clone().into(),
        Rc::new(RefCell::new(VirtualClock::new())),
    )?;
    assert!(client.handles_order_venue(Venue::from("LIGHTER")));
    assert!(!client.handles_order_venue(Venue::from("HYPERLIQUID")));
    assert!(client.requires_authoritative_fills() && client.retain_unresolved_submissions());
    client.start()?;
    let ((), (mut user, mut write)) = tokio::try_join!(client.connect(), server(&listener))?;
    assert!(matches!(rx.recv().await, Some(ExecutionEvent::Account(_))));
    cache.borrow_mut().add_instrument(btc_instrument(&o))?;
    let clock = Rc::new(RefCell::new(VirtualClock::new()));
    let mut engine = ExecutionEngine::new(clock, cache.clone(), None);
    let id = client.client_id();
    engine.register_client(client)?;
    engine.register_venue_routing(id, o.instrument_id().venue)?;
    engine.execute(TradingCommand::SubmitOrder(SubmitOrder::from_order(
        &o,
        trader,
        None,
        None,
        UUID4::new(),
        now(),
    )));
    let Some(ExecutionEvent::Order(event @ OrderEventAny::Submitted(_))) = rx.recv().await else {
        anyhow::bail!("missing submitted")
    };
    engine.process(&event);
    let cached = || cache.borrow().try_order_owned(&o.client_order_id());
    assert_eq!(cached()?.status(), OrderStatus::Submitted);
    let place = receive(&mut write).await?;
    let key = place
        .pointer("/request/orders/0/c")
        .context("missing cloid")?;
    assert_eq!(place.pointer("/request/type"), Some(&json!("place")));
    send(&mut write,json!({"id":1,"status":"ok","data":[{"status":"accepted","cloid":key,"orderId":"venue-1","venue":"lighter","size":"0.01"}]})).await?;
    write.send(Message::Ping(vec![1].into())).await?;
    assert!(matches!(write.next().await, Some(Ok(Message::Pong(_)))));
    assert!(rx.try_recv().is_err());
    send(&mut user, update(key, "open", "0")).await?;
    apply_report(&mut engine, &mut rx).await?;
    assert_eq!(cached()?.status(), OrderStatus::Accepted);
    let fill = json!({"status":"ok","topic":"userFills","data":{"user":USER,"type":"update","userFills":[{
        "fillId":"f1","orderId":"venue-1","cloid":key,"venue":"lighter","a":"BTC","b":"buy","price":"64000","size":"0.002",
        "liquidityRole":"maker","createdAtMs":1_780_000_000_010_u64,"fees":{"exchange":"0.01","mosaiq":"0.02","priority":"0"}
    }]}});
    engine.execute(TradingCommand::CancelOrder(CancelOrder::new(
        trader,
        Some(id),
        o.strategy_id(),
        o.instrument_id(),
        o.client_order_id(),
        cached()?.venue_order_id(),
        UUID4::new(),
        now(),
        None,
        None,
    )));
    let cancel = receive(&mut write).await?;
    assert_eq!(cancel.pointer("/request/orders/0/c"), Some(key));
    assert_eq!(cancel.pointer("/request/type"), Some(&json!("cancel")));
    send(&mut write,json!({"id":2,"status":"ok","data":[{"status":"accepted","cloid":key,"orderId":"cancel-2","venue":"lighter"}]})).await?;
    send(&mut user, update(key, "cancelled", "0.002")).await?;
    apply_report(&mut engine, &mut rx).await?;
    assert_eq!(cached()?.status(), OrderStatus::Accepted);
    assert!(cached()?.filled_qty().is_zero());
    send(&mut user, fill.clone()).await?;
    send(&mut user, fill).await?;
    apply_report(&mut engine, &mut rx).await?;
    assert_eq!(cached()?.filled_qty(), Quantity::from("0.002"));
    assert_eq!(cached()?.status(), OrderStatus::Canceled);
    assert_eq!(
        cached()?
            .venue_order_id()
            .context("missing order id")?
            .as_str(),
        "venue-1"
    );
    engine.disconnect().await?;
    engine.stop();
    Ok(())
}

#[tokio::test]
async fn lighter_order_lifecycle() -> Result<()> {
    timeout(Duration::from_secs(8), lifecycle()).await?
}

#[test]
fn routes_are_unique_and_writes_are_opt_in() -> Result<()> {
    let mut c = config();
    assert!(!c.writes_enabled);
    assert!(!format!("{c:?}").contains("loopback-test-only"));
    c.validate()?;
    c.routes.extend(c.routes.clone());
    assert!(c.validate().is_err());
    let mut c = config();
    c.routes.first_mut().context("missing route")?.venue = "hyperliquid".into();
    assert!(c.validate().is_err());
    Ok(())
}

async fn uncertain_write() -> Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let mut c = config();
    c.writes_enabled = true;
    c.base = format!("http://{}", listener.local_addr()?);
    let cache = Rc::new(RefCell::new(Cache::default()));
    let (tx, mut rx) = mpsc::unbounded_channel();
    replace_exec_event_sender(tx);
    let o = order("O-2");
    let trader = o.trader_id();
    let mut client = MosaiqExecutionClientFactory.create(
        trader,
        "MOSAIQ",
        &c,
        cache.clone().into(),
        Rc::new(RefCell::new(VirtualClock::new())),
    )?;
    client.start()?;
    let ((), (mut user, mut write)) = tokio::try_join!(client.connect(), server(&listener))?;
    assert!(matches!(rx.recv().await, Some(ExecutionEvent::Account(_))));
    let submit = |ord: &OrderAny| -> Result<()> {
        cache
            .borrow_mut()
            .add_order(ord.clone(), None, Some(client.client_id()), false)?;
        client.submit_order(SubmitOrder::from_order(
            ord,
            trader,
            Some(client.client_id()),
            None,
            UUID4::new(),
            now(),
        ))
    };
    submit(&o)?;
    assert!(matches!(
        rx.recv().await,
        Some(ExecutionEvent::Order(OrderEventAny::Submitted(_)))
    ));
    let place = receive(&mut write).await?;
    let key = place
        .pointer("/request/orders/0/c")
        .context("missing key")?;
    send(&mut write,json!({"id":1,"status":"ok","data":[{
        "status":"error","code":"request_uncertain","detail":"timeout","maybeSent":true,"cloid":key
    }]})).await?;
    write.send(Message::Ping(vec![2].into())).await?;
    assert!(matches!(write.next().await, Some(Ok(Message::Pong(_)))));
    assert!(rx.try_recv().is_err());
    submit(&order("O-3"))?;
    assert!(matches!(
        rx.recv().await,
        Some(ExecutionEvent::Order(OrderEventAny::Denied(_)))
    ));
    client.cancel_order(CancelOrder::new(
        trader,
        Some(client.client_id()),
        o.strategy_id(),
        o.instrument_id(),
        o.client_order_id(),
        None,
        UUID4::new(),
        now(),
        None,
        None,
    ))?;
    let cancel = receive(&mut write).await?;
    assert_eq!(cancel.pointer("/request/type"), Some(&json!("cancel")));
    assert_eq!(cancel.pointer("/request/orders/0/c"), Some(key));
    send(&mut write,json!({"id":2,"status":"error","data":{"code":"rate_limited","detail":"rate_limited","retryAfterMs":30000}})).await?;
    assert!(matches!(
        rx.recv().await,
        Some(ExecutionEvent::Order(OrderEventAny::CancelRejected(_)))
    ));
    send(&mut user,json!({"status":"ok","topic":"userFills","data":{"user":"0x0000000000000000000000000000000000000002","type":"update","userFills":[]}})).await?;
    while client.is_connected() {
        tokio::task::yield_now().await;
    }
    client.disconnect().await?;
    assert!(rx.try_recv().is_err());
    Ok(())
}

#[tokio::test]
async fn ambiguity_preserves_cancel_path_and_wrong_user_ends_session() -> Result<()> {
    timeout(Duration::from_secs(8), uncertain_write()).await?
}

fn paper(o: &OrderAny, config: PaperConfig) -> Result<PaperSession> {
    let mut sim = PaperSession::new(o.trader_id(), btc_instrument(o), config)?;
    let ts = now();
    sim.on_quote(&QuoteTick {
        instrument_id: o.instrument_id(),
        bid_price: Price::from("64000.0"),
        ask_price: Price::from("64000.1"),
        bid_size: Quantity::from("1.00000"),
        ask_size: Quantity::from("0.00400"),
        ts_event: ts,
        ts_init: ts,
    })?;
    Ok(sim)
}

#[test]
fn paper_partial_modify_and_cancel() -> Result<()> {
    let o = order("P-1");
    let id = o.client_order_id();
    let mut sim = paper(&o, PaperConfig::vanilla(o.instrument_id())?)?;
    sim.submit(&o)?;
    assert_eq!(sim.order(id)?.status(), OrderStatus::Accepted);
    assert!(sim.submit(&o).is_err());
    let ts = now();
    let mut trade = TradeTick {
        instrument_id: o.instrument_id(),
        price: Price::from("63999.9"),
        size: Quantity::from("0.00400"),
        aggressor_side: AggressorSide::Sell,
        trade_id: TradeId::from("p1"),
        ts_event: 1_u64.into(),
        ts_init: ts,
    };
    assert_eq!(sim.on_trade(&trade)?, Vec::<OrderEventAny>::new());
    trade.ts_event = ts;
    assert!(matches!(
        sim.on_trade(&trade)?.as_slice(),
        [OrderEventAny::Filled(_)]
    ));
    assert_eq!(sim.on_trade(&trade)?, Vec::<OrderEventAny>::new());
    let partial = sim.order(id)?;
    assert_eq!(partial.status(), OrderStatus::PartiallyFilled);
    assert_eq!(
        partial.commissions()[&Currency::USDC()],
        Money::from("0.01024000 USDC")
    );
    sim.modify(id, Some(Quantity::from("0.00900")), None)?;
    assert_eq!(sim.order(id)?.leaves_qty(), Quantity::from("0.00500"));
    sim.cancel(id)?;
    assert_eq!(sim.order(id)?.status(), OrderStatus::Canceled);
    assert!(sim.cancel(id).is_err());
    Ok(())
}

#[test]
fn paper_ioc_remainder_is_canceled() -> Result<()> {
    let id = ClientOrderId::from("P-IOC");
    let o = OrderTestBuilder::new(OrderType::Limit)
        .instrument_id(InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"))
        .client_order_id(id)
        .side(OrderSide::Buy)
        .quantity(Quantity::from("0.01000"))
        .price(Price::from("64000.1"))
        .time_in_force(TimeInForce::Ioc)
        .build();
    let mut sim = paper(&o, PaperConfig::vanilla(o.instrument_id())?)?;
    let events = sim.submit(&o)?;
    assert!(matches!(
        events.as_slice(),
        [
            OrderEventAny::Submitted(_),
            OrderEventAny::Accepted(_),
            OrderEventAny::Filled(_),
            OrderEventAny::Canceled(_)
        ]
    ));
    let cached = sim.order(id)?;
    assert_eq!(cached.status(), OrderStatus::Canceled);
    assert_eq!(cached.filled_qty(), Quantity::from("0.00400"));
    assert_eq!(
        cached.commissions()[&Currency::USDC()],
        Money::from("0.08192013 USDC")
    );
    Ok(())
}

#[test]
fn paper_reserves_last_unit_for_cancel() -> Result<()> {
    let o = order("P-2");
    let id = o.client_order_id();
    let mut config = PaperConfig::vanilla(o.instrument_id())?;
    config.units_per_minute = 2;
    config.cancel_reserve = 1;
    let mut sim = paper(&o, config)?;
    sim.submit(&o)?;
    let denied = order("P-3");
    sim.submit(&denied)?;
    assert_eq!(
        sim.order(denied.client_order_id())?.status(),
        OrderStatus::Denied
    );
    sim.cancel(id)?;
    assert_eq!(sim.order(id)?.status(), OrderStatus::Canceled);
    Ok(())
}
