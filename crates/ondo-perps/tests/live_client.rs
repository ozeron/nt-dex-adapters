//! Loopback peers drive the public data client through reconnect and recovery.

use std::{num::NonZeroUsize, time::Duration};

use anyhow::Context;
use futures_util::{SinkExt, StreamExt};
use nautilus_common::{
    clients::DataClient,
    live::{runner::replace_data_event_sender, sender::EventSender},
    messages::{
        DataEvent,
        data::{
            DataResponse, RequestInstrument, RequestTrades, SubscribeBookDeltas, SubscribeQuotes,
            SubscribeTrades, UnsubscribeBookDeltas, UnsubscribeQuotes,
        },
    },
};
use nautilus_core::{UUID4, UnixNanos, datetime::iso8601_to_unix_nanos};
use nautilus_model::{
    data::{Data, OrderBookDeltas, QuoteTick, TradeTick},
    enums::BookType,
    identifiers::{ClientId, InstrumentId},
    instruments::Instrument,
};
use nt_dex_ondo_perps::{
    ONDO_PERPS, config::OndoDataClientConfig, data::OndoDataClient, instrument_id,
};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    sync::{mpsc, oneshot},
    time::timeout,
};
use tokio_tungstenite::{WebSocketStream, accept_async, tungstenite::Message};

const MARKETS: &str = include_str!("../test_data/markets.jsonl");
const HISTORY: &str = include_str!("../test_data/trades-ws.jsonl");
const QUOTES: &str = include_str!("../test_data/other-ws.jsonl");
const DEPTH: &str = include_str!("../test_data/depth.jsonl");
const BTC_DEPTH: &str = include_str!("../test_data/btc-full-depth.jsonl");
const WAIT: Duration = Duration::from_secs(5);

fn update_fixture(file: &str, session: &str, channel: &str) -> anyhow::Result<Value> {
    for line in file.lines() {
        let row: Value = serde_json::from_str(line)?;
        if field(&row, "kind")? == "ws" && field(&row, "session").ok() == Some(session) {
            let frame: Value = serde_json::from_str(field(&row, "raw")?)?;
            if field(&frame, "type")? == "update" && field(&frame, "channel").ok() == Some(channel)
            {
                return frame
                    .get("data")
                    .cloned()
                    .context("missing fixture update data");
            }
        }
    }
    anyhow::bail!("missing update fixture for {channel}")
}

async fn receive_http(listener: &TcpListener) -> anyhow::Result<(String, TcpStream)> {
    let (socket, _) = timeout(WAIT, listener.accept()).await??;
    let mut req = BufReader::new(socket);
    let mut request = String::new();
    req.read_line(&mut request).await?;
    let mut header = String::new();
    loop {
        header.clear();
        if req.read_line(&mut header).await? == 0 || header == "\r\n" {
            break;
        }
        assert!(!header.to_ascii_lowercase().starts_with("authorization:"));
    }
    Ok((request, req.into_inner()))
}

async fn reply(mut socket: TcpStream, body: &str) -> anyhow::Result<()> {
    let bytes = format!(
        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    socket.write_all(bytes.as_bytes()).await?;
    Ok(())
}

async fn next_command(socket: &mut WebSocketStream<TcpStream>) -> anyhow::Result<Value> {
    loop {
        let message = timeout(WAIT, socket.next())
            .await?
            .context("WebSocket command")??;
        let Message::Text(text) = message else {
            continue;
        };
        let cmd: Value = serde_json::from_str(&text)?;
        if field(&cmd, "op")? == "ping" {
            socket.send(Message::text(r#"{"type":"pong"}"#)).await?;
        } else {
            return Ok(cmd);
        }
    }
}

async fn accept_subscriptions(
    listener: &TcpListener,
) -> anyhow::Result<WebSocketStream<TcpStream>> {
    let (stream, _) = timeout(WAIT, listener.accept()).await??;
    let mut socket = accept_async(stream).await?;
    let trade = next_command(&mut socket).await?;
    let quote = next_command(&mut socket).await?;
    assert_eq!(
        trade,
        json!({"op":"subscribe","channel":"tradesPerps","markets":["US500-USD.P"],"numPastTrades":0})
    );
    assert_eq!(
        quote,
        json!({"op":"subscribe","channel":"topOfBooksPerps","markets":["US500-USD.P"]})
    );
    Ok(socket)
}

async fn send_update(
    socket: &mut WebSocketStream<TcpStream>,
    kind: &str,
    data: Value,
) -> anyhow::Result<()> {
    let frame = json!({"type":"update","channel":kind,"data":data});
    socket.send(Message::text(frame.to_string())).await?;
    Ok(())
}

async fn ack_depth(
    socket: &mut WebSocketStream<TcpStream>,
    mut command: Value,
) -> anyhow::Result<()> {
    let kind = if field(&command, "op")? == "subscribe" {
        "subscribed"
    } else {
        "unsubscribed"
    };
    if command.get("limit").and_then(Value::as_u64) == Some(0) {
        command
            .as_object_mut()
            .context("depth command")?
            .remove("limit");
    }
    let frame = json!({"type":kind,"channel":"depthBooksPerps","data":command});
    socket.send(Message::text(frame.to_string())).await?;
    Ok(())
}

fn as_book(event: &DataEvent) -> Option<OrderBookDeltas> {
    match event {
        DataEvent::Data(Data::BookDeltas(book)) => Some(OrderBookDeltas::clone(book)),
        _ => None,
    }
}

fn book_subscription(id: InstrumentId, depth: Option<NonZeroUsize>) -> SubscribeBookDeltas {
    SubscribeBookDeltas::new(
        id,
        BookType::L2_MBP,
        Some(ClientId::new(ONDO_PERPS)),
        None,
        UUID4::new(),
        UnixNanos::default(),
        depth,
        true,
        None,
        None,
    )
}

fn book_unsubscribe(id: InstrumentId) -> UnsubscribeBookDeltas {
    UnsubscribeBookDeltas::new(
        id,
        Some(ClientId::new(ONDO_PERPS)),
        None,
        UUID4::new(),
        UnixNanos::default(),
        None,
        None,
    )
}

async fn serve_market_fixture(listener: TcpListener) -> anyhow::Result<()> {
    let metadata: Value = serde_json::from_str(MARKETS.lines().next().context("market fixture")?)?;
    let (request, socket) = receive_http(&listener).await?;
    assert!(request.starts_with("GET /v1/markets "));
    reply(socket, field(&metadata, "raw")?).await
}

#[tokio::test]
async fn full_depth_and_subscription_depth_override_use_the_requested_wire_limits()
-> anyhow::Result<()> {
    let full = update_fixture(DEPTH, "depth-full", "depthBooksPerps")?;
    let shallow = update_fixture(DEPTH, "depth-limit-3", "depthBooksPerps")?;
    let http = TcpListener::bind("127.0.0.1:0").await?;
    let ws = TcpListener::bind("127.0.0.1:0").await?;
    let config = OndoDataClientConfig {
        url_http: format!("http://{}", http.local_addr()?),
        url_ws: format!("ws://{}", ws.local_addr()?),
        book_depth: 0,
        ..Default::default()
    };
    let http_task = tokio::spawn(serve_market_fixture(http));
    let ws_task = tokio::spawn(async move {
        let (stream, _) = timeout(WAIT, ws.accept()).await??;
        let mut socket = accept_async(stream).await?;
        let subscribe = next_command(&mut socket).await?;
        assert_eq!(
            subscribe,
            json!({"op":"subscribe","channel":"depthBooksPerps","markets":["US500-USD.P"],"limit":0})
        );
        ack_depth(&mut socket, subscribe).await?;
        send_update(&mut socket, "depthBooksPerps", full.clone()).await?;

        let unsubscribe = next_command(&mut socket).await?;
        assert_eq!(
            unsubscribe,
            json!({"op":"unsubscribe","channel":"depthBooksPerps","markets":["US500-USD.P"],"limit":0})
        );
        send_update(&mut socket, "depthBooksPerps", full).await?;
        ack_depth(&mut socket, unsubscribe).await?;
        let subscribe = next_command(&mut socket).await?;
        assert_eq!(
            subscribe,
            json!({"op":"subscribe","channel":"depthBooksPerps","markets":["US500-USD.P"],"limit":3})
        );
        ack_depth(&mut socket, subscribe).await?;
        send_update(&mut socket, "depthBooksPerps", shallow).await
    });

    let (sender, mut events) = mpsc::unbounded_channel();
    replace_data_event_sender(EventSender::from(sender));
    let client_id = ClientId::new(ONDO_PERPS);
    let id = instrument_id("US500-USD.P")?;
    let mut client = OndoDataClient::new(client_id, &config)?;
    client.connect().await?;
    client.subscribe_book_deltas(book_subscription(id, None))?;
    let full_book = event(&mut events, as_book).await?;
    assert_eq!(full_book.instrument_id, id);
    assert_eq!(full_book.deltas.len(), 161);
    assert!(
        client
            .subscribe_book_deltas(book_subscription(id, NonZeroUsize::new(3)))
            .is_err()
    );
    client.unsubscribe_book_deltas(&book_unsubscribe(id))?;
    client.subscribe_book_deltas(book_subscription(id, NonZeroUsize::new(3)))?;
    let shallow_book = event(&mut events, as_book).await?;
    assert_eq!(shallow_book.instrument_id, id);
    assert_eq!(shallow_book.deltas.len(), 7);
    client.disconnect().await?;
    timeout(WAIT, http_task).await???;
    timeout(WAIT, ws_task).await???;
    Ok(())
}

#[tokio::test]
async fn repeated_depth_limit_waits_for_the_new_acknowledgement() -> anyhow::Result<()> {
    let shallow = update_fixture(DEPTH, "depth-limit-3", "depthBooksPerps")?;
    let expected_time = iso8601_to_unix_nanos(field(&shallow[0], "time")?)?;
    let mut stale = shallow.clone();
    stale[0]["time"] = json!("2026-11-22T12:00:00Z");
    let http = TcpListener::bind("127.0.0.1:0").await?;
    let ws = TcpListener::bind("127.0.0.1:0").await?;
    let config = OndoDataClientConfig {
        url_http: format!("http://{}", http.local_addr()?),
        url_ws: format!("ws://{}", ws.local_addr()?),
        book_depth: 0,
        ..Default::default()
    };
    let http_task = tokio::spawn(serve_market_fixture(http));
    let (saw_old_subscribe, old_subscribe) = oneshot::channel();
    let (saw_full_demand, full_demand) = oneshot::channel();
    let (release_old_ack, release) = oneshot::channel();
    let ws_task = tokio::spawn(async move {
        let (stream, _) = timeout(WAIT, ws.accept()).await??;
        let mut socket = accept_async(stream).await?;
        let old = next_command(&mut socket).await?;
        assert_eq!(old["limit"], 3);
        saw_old_subscribe.send(()).expect("client waiting");
        assert!(
            timeout(Duration::from_millis(100), next_command(&mut socket))
                .await
                .is_err()
        );
        saw_full_demand.send(()).expect("client waiting");
        timeout(WAIT, release).await??;
        ack_depth(&mut socket, old.clone()).await?;
        send_update(&mut socket, "depthBooksPerps", stale).await?;
        let retired = next_command(&mut socket).await?;
        assert_eq!(retired["op"], "unsubscribe");
        assert_eq!(retired["limit"], 3);
        ack_depth(&mut socket, retired).await?;
        let fresh = next_command(&mut socket).await?;
        assert_eq!(fresh, old);
        ack_depth(&mut socket, fresh).await?;
        send_update(&mut socket, "depthBooksPerps", shallow).await
    });
    let (sender, mut events) = mpsc::unbounded_channel();
    replace_data_event_sender(EventSender::from(sender));
    let id = instrument_id("US500-USD.P")?;
    let mut client = OndoDataClient::new(ClientId::new(ONDO_PERPS), &config)?;
    client.connect().await?;
    client.subscribe_book_deltas(book_subscription(id, NonZeroUsize::new(3)))?;
    timeout(WAIT, old_subscribe).await??;
    client.unsubscribe_book_deltas(&book_unsubscribe(id))?;
    client.subscribe_book_deltas(book_subscription(id, None))?;
    timeout(WAIT, full_demand).await??;
    client.unsubscribe_book_deltas(&book_unsubscribe(id))?;
    client.subscribe_book_deltas(book_subscription(id, NonZeroUsize::new(3)))?;
    release_old_ack.send(()).expect("peer waiting");
    assert_eq!(event(&mut events, as_book).await?.ts_event, expected_time);
    client.disconnect().await?;
    timeout(WAIT, http_task).await???;
    timeout(WAIT, ws_task).await???;
    Ok(())
}

async fn accept_mixed_depth(
    listener: &TcpListener,
) -> anyhow::Result<(WebSocketStream<TcpStream>, Value, Value)> {
    let (stream, _) = timeout(WAIT, listener.accept()).await??;
    let mut socket = accept_async(stream).await?;
    let (mut full, mut capped) = (None, None);
    for _ in 0..3 {
        let req = next_command(&mut socket).await?;
        assert_eq!(field(&req, "op")?, "subscribe");
        let limit = req.get("limit").and_then(Value::as_u64);
        let markets = req.get("markets");
        match field(&req, "channel")? {
            "depthBooksPerps" if limit == Some(0) => {
                assert_eq!(markets, Some(&json!(["US500-USD.P"])));
                full = Some(req);
            }
            "depthBooksPerps" => {
                assert_eq!(limit, Some(3));
                assert_eq!(markets, Some(&json!(["BTC-USD.P"])));
                capped = Some(req);
            }
            "topOfBooksPerps" => assert_eq!(markets, Some(&json!(["US500-USD.P"]))),
            channel => anyhow::bail!("unexpected channel {channel}"),
        }
    }
    Ok((
        socket,
        full.context("full depth")?,
        capped.context("capped depth")?,
    ))
}

#[tokio::test]
async fn depth_timeout_restores_mixed_caps_and_bad_books_leave_quotes_live() -> anyhow::Result<()> {
    let full = update_fixture(DEPTH, "depth-full", "depthBooksPerps")?;
    let shallow = update_fixture(DEPTH, "depth-limit-3", "depthBooksPerps")?;
    let btc = update_fixture(BTC_DEPTH, "full-depth-live", "depthBooksPerps")?;
    let btc = json!({
        "market": "BTC-USD.P", "time": btc[0]["time"],
        "bids": [btc[0]["bids"][0]], "asks": [btc[0]["asks"][0]]
    });
    let quotes = update_fixture(QUOTES, "main-1", "topOfBooksPerps")?;
    let http = TcpListener::bind("127.0.0.1:0").await?;
    let ws = TcpListener::bind("127.0.0.1:0").await?;
    let config = OndoDataClientConfig {
        url_http: format!("http://{}", http.local_addr()?),
        url_ws: format!("ws://{}", ws.local_addr()?),
        io_timeout_secs: 1,
        book_depth: 0,
        max_full_depth_markets: 1,
        depth_rows_per_message: 8,
        ..Default::default()
    };
    let http_task = tokio::spawn(serve_market_fixture(http));
    let ws_task = tokio::spawn(async move {
        let (mut first, _, capped) = accept_mixed_depth(&ws).await?;
        ack_depth(&mut first, capped).await?;
        send_update(&mut first, "topOfBooksPerps", quotes.clone()).await?;
        assert!(
            timeout(Duration::from_secs(3), next_command(&mut first))
                .await?
                .is_err()
        );
        let (mut second, full_cmd, capped_cmd) = accept_mixed_depth(&ws).await?;
        ack_depth(&mut second, full_cmd).await?;
        ack_depth(&mut second, capped_cmd).await?;
        send_update(&mut second, "depthBooksPerps", json!([full[0], btc])).await?;
        let malformed =
            json!({"market":"US500-USD.P", "time": shallow[0]["time"], "asks":"bad", "bids":[]});
        send_update(&mut second, "depthBooksPerps", json!([malformed])).await?;
        let mut crossed = shallow.clone();
        crossed[0]["asks"][0][0] = crossed[0]["bids"][0][0].clone();
        send_update(&mut second, "depthBooksPerps", crossed).await?;
        send_update(&mut second, "topOfBooksPerps", quotes).await?;
        send_update(&mut second, "depthBooksPerps", shallow).await
    });
    let (sender, mut events) = mpsc::unbounded_channel();
    replace_data_event_sender(EventSender::from(sender));
    let client_id = ClientId::new(ONDO_PERPS);
    let us = instrument_id("US500-USD.P")?;
    let btc = instrument_id("BTC-USD.P")?;
    let mut client = OndoDataClient::new(client_id, &config)?;
    client.connect().await?;
    client.subscribe_book_deltas(book_subscription(us, None))?;
    assert!(
        client
            .subscribe_book_deltas(book_subscription(btc, None))
            .is_err()
    );
    client.subscribe_book_deltas(book_subscription(btc, NonZeroUsize::new(3)))?;
    client.subscribe_quotes(SubscribeQuotes::new(
        us,
        Some(client_id),
        None,
        UUID4::new(),
        UnixNanos::default(),
        None,
        None,
    ))?;
    assert_eq!(event(&mut events, as_quote).await?.instrument_id, us);
    let live_book = event(&mut events, as_book).await?;
    assert_eq!(live_book.instrument_id, btc);
    assert_eq!(live_book.deltas.len(), 3);
    assert_eq!(event(&mut events, as_quote).await?.instrument_id, us);
    let recovered_book = event(&mut events, as_book).await?;
    assert_eq!(recovered_book.instrument_id, us);
    assert_eq!(recovered_book.deltas.len(), 7);
    client.disconnect().await?;
    timeout(WAIT, http_task).await???;
    timeout(WAIT, ws_task).await???;
    Ok(())
}

async fn event<T>(
    events: &mut mpsc::UnboundedReceiver<DataEvent>,
    get: impl Fn(&DataEvent) -> Option<T>,
) -> anyhow::Result<T> {
    timeout(WAIT, async {
        loop {
            let event = events.recv().await.context("Ondo actor receiver")?;
            if let Some(result) = get(&event) {
                return Ok(result);
            }
        }
    })
    .await?
}

fn as_trade(value: &DataEvent) -> Option<TradeTick> {
    if let DataEvent::Data(Data::Trade(tick)) = value {
        Some(*tick)
    } else {
        None
    }
}

fn as_quote(value: &DataEvent) -> Option<QuoteTick> {
    if let DataEvent::Data(Data::Quote(tick)) = value {
        Some(*tick)
    } else {
        None
    }
}

fn field<'a>(value: &'a Value, name: &str) -> anyhow::Result<&'a str> {
    value
        .get(name)
        .and_then(Value::as_str)
        .with_context(|| format!("missing Ondo mock field {name}"))
}

async fn recovery_http(
    listener: TcpListener,
    metadata: Value,
    first_page: Value,
    last_page: Value,
    wait_release_rest: oneshot::Receiver<()>,
) -> anyhow::Result<()> {
    let (request, socket) = receive_http(&listener).await?;
    assert_eq!(request, "GET /v1/markets HTTP/1.1\r\n");
    reply(socket, field(&metadata, "raw")?).await?;
    let (request, socket) = receive_http(&listener).await?;
    assert!(request.contains("/v1/perps/trades?market=US500-USD.P&limit=1000"));
    wait_release_rest.await?;
    reply(socket, &first_page.to_string()).await?;
    let (request, socket) = receive_http(&listener).await?;
    assert!(request.contains("cursor=next%2F%2B"));
    reply(socket, &last_page.to_string()).await
}

async fn recovery_socket(
    ws: TcpListener,
    first_socket_anchor: Value,
    live: Value,
    quotes: Value,
    wait_drop_first: oneshot::Receiver<()>,
) -> anyhow::Result<()> {
    let mut socket = accept_subscriptions(&ws).await?;
    send_update(&mut socket, "tradesPerps", json!([first_socket_anchor])).await?;
    wait_drop_first.await?;
    socket.close(None).await?;
    let mut socket = accept_subscriptions(&ws).await?;
    send_update(&mut socket, "tradesPerps", json!([live, live])).await?;
    send_update(&mut socket, "topOfBooksPerps", quotes.clone()).await?;
    let cmd = next_command(&mut socket).await?;
    assert_eq!(
        cmd,
        json!({"op":"unsubscribe","channel":"topOfBooksPerps","markets":["US500-USD.P"]})
    );
    send_update(&mut socket, "topOfBooksPerps", quotes).await?;
    while let Some(message) = timeout(WAIT, socket.next()).await? {
        if matches!(message?, Message::Close(_)) {
            break;
        }
    }
    Ok::<_, anyhow::Error>(())
}

#[tokio::test]
async fn reconnect_paginates_trades_without_stalling_quotes_and_retires_demand()
-> anyhow::Result<()> {
    reconnect(true).await
}

#[tokio::test]
async fn missing_anchor_releases_live_trade_without_unproven_backfill() -> anyhow::Result<()> {
    reconnect(false).await
}

fn subscribe(
    client: &mut OndoDataClient,
    id: InstrumentId,
    client_id: ClientId,
    stamp: UnixNanos,
) -> anyhow::Result<()> {
    client.subscribe_trades(SubscribeTrades::new(
        id,
        Some(client_id),
        None,
        UUID4::new(),
        stamp,
        None,
        None,
    ))?;
    client.subscribe_quotes(SubscribeQuotes::new(
        id,
        Some(client_id),
        None,
        UUID4::new(),
        stamp,
        None,
        None,
    ))?;
    Ok(())
}

async fn reconnect(anchor_available: bool) -> anyhow::Result<()> {
    let captured = update_fixture(HISTORY, "trades-history", "tradesPerps")?;
    let [anchor, missing, first, ..] = captured.as_array().context("startup trades")?.as_slice()
    else {
        anyhow::bail!("expected at least three captured fills");
    };
    let (anchor, missing, first) = (anchor.clone(), missing.clone(), first.clone());
    assert_eq!(field(&anchor, "time")?, field(&first, "time")?);
    let quotes = update_fixture(QUOTES, "main-1", "topOfBooksPerps")?;
    let metadata: Value = serde_json::from_str(MARKETS.lines().next().context("market fixture")?)?;
    let http = TcpListener::bind("127.0.0.1:0").await?;
    let ws = TcpListener::bind("127.0.0.1:0").await?;
    let config = OndoDataClientConfig {
        url_http: format!("http://{}", http.local_addr()?),
        url_ws: format!("ws://{}", ws.local_addr()?),
        ..Default::default()
    };
    let first_page = json!({"success":true,"result":[first],"pageInfo":{"nextCursor":"next/+"}});
    let page_tail = if anchor_available {
        json!([missing, anchor])
    } else {
        json!([missing])
    };
    let last_page = json!({"success":true,"result":page_tail,"pageInfo":{"nextCursor":""}});
    let (drop_first, wait_drop_first) = oneshot::channel();
    let (release_rest, wait_release_rest) = oneshot::channel();
    let http_task = tokio::spawn(recovery_http(
        http,
        metadata,
        first_page,
        last_page,
        wait_release_rest,
    ));
    let first_socket_anchor = anchor.clone();
    let live = first.clone();
    let ws_task = tokio::spawn(recovery_socket(
        ws,
        first_socket_anchor,
        live,
        quotes,
        wait_drop_first,
    ));

    let (sender, mut events) = mpsc::unbounded_channel();
    replace_data_event_sender(EventSender::from(sender));
    let client_id = ClientId::new(ONDO_PERPS);
    let id = instrument_id("US500-USD.P")?;
    let mut client = OndoDataClient::new(client_id, &config)?;
    client.connect().await?;
    let stamp = UnixNanos::default();
    subscribe(&mut client, id, client_id, stamp)?;
    assert_eq!(
        event(&mut events, as_trade).await?.trade_id.as_str(),
        field(&anchor, "id")?
    );
    drop_first
        .send(())
        .map_err(|()| anyhow::anyhow!("socket did not wait for disconnect"))?;
    let quote_tick = event(&mut events, as_quote).await?;
    assert_eq!(quote_tick.instrument_id, id);
    release_rest
        .send(())
        .map_err(|()| anyhow::anyhow!("REST recovery did not wait"))?;
    let first_after_gap = event(&mut events, as_trade).await?;
    if anchor_available {
        let resumed = event(&mut events, as_trade).await?;
        assert_eq!(first_after_gap.trade_id.as_str(), field(&missing, "id")?);
        assert_eq!(resumed.trade_id.as_str(), field(&first, "id")?);
        assert_eq!(first_after_gap.ts_init, resumed.ts_init);
        assert_eq!(first_after_gap.ts_event, resumed.ts_event);
    } else {
        assert_eq!(first_after_gap.trade_id.as_str(), field(&first, "id")?);
    }
    client.unsubscribe_quotes(&UnsubscribeQuotes::new(
        id,
        Some(client_id),
        None,
        UUID4::new(),
        stamp,
        None,
        None,
    ))?;
    assert!(
        timeout(Duration::from_millis(200), events.recv())
            .await
            .is_err()
    );
    client.disconnect().await?;
    assert!(client.is_disconnected());
    timeout(WAIT, http_task).await???;
    timeout(WAIT, ws_task).await???;
    Ok(())
}

#[tokio::test]
async fn explicit_requests_fetch_fresh_metadata_and_preserve_correlation() -> anyhow::Result<()> {
    let ws = TcpListener::bind("127.0.0.1:0").await?;
    let http = TcpListener::bind("127.0.0.1:0").await?;
    let config = OndoDataClientConfig {
        url_http: format!("http://{}", http.local_addr()?),
        url_ws: format!("ws://{}", ws.local_addr()?),
        ..Default::default()
    };
    let ws_task = tokio::spawn(async move {
        let (tcp, _) = ws.accept().await?;
        let mut socket = accept_async(tcp).await?;
        while let Some(frame) = socket.next().await {
            if matches!(frame?, Message::Close(_)) {
                break;
            }
        }
        Ok::<_, anyhow::Error>(())
    });
    let row: Value = serde_json::from_str(MARKETS.lines().next().context("market fixture")?)?;
    let initial = field(&row, "raw")?.to_owned();
    let mut changed: Value = serde_json::from_str(&initial)?;
    let pairs = changed
        .pointer_mut("/result/perps/tradingPairs")
        .and_then(Value::as_array_mut)
        .context("market list")?;
    let us500 = pairs
        .iter_mut()
        .find(|row| field(row, "market").ok() == Some("US500-USD.P"))
        .context("US500 market")?;
    *us500
        .get_mut("quoteIncrement")
        .context("US500 price increment")? = json!("0.02");
    let history = update_fixture(HISTORY, "trades-history", "tradesPerps")?;
    let [older, newer, ..] = history.as_array().context("trade fixture data")?.as_slice() else {
        anyhow::bail!("two fixture trades required");
    };
    let expected = field(older, "id")?.to_owned();
    let response = json!({"success":true,"result":[newer,older],"pageInfo":{}});
    let first_page = json!({"success":true,"result":[newer],"pageInfo":{"nextCursor":"older"}});
    let http_task = tokio::spawn(async move {
        for (url, body) in [
            ("/v1/markets", initial),
            ("/v1/markets", changed.to_string()),
            (
                "/v1/perps/trades?market=US500-USD.P&limit=1000",
                response.to_string(),
            ),
            (
                "/v1/perps/trades?market=US500-USD.P&limit=17",
                first_page.to_string(),
            ),
            (
                "/v1/perps/trades?market=US500-USD.P&limit=16&cursor=older",
                "{}".to_owned(),
            ),
        ] {
            let (request, socket) = receive_http(&http).await?;
            assert_eq!(request, format!("GET {url} HTTP/1.1\r\n"));
            reply(socket, &body).await?;
        }
        Ok::<_, anyhow::Error>(())
    });

    let (sender, mut events) = mpsc::unbounded_channel();
    replace_data_event_sender(EventSender::from(sender));
    let client_id = ClientId::new(ONDO_PERPS);
    let id = instrument_id("US500-USD.P")?;
    let mut client = OndoDataClient::new(client_id, &config)?;
    client.connect().await?;
    assert_correlated_requests(&client, &mut events, id, &expected).await?;
    client.disconnect().await?;
    timeout(WAIT, ws_task).await???;
    timeout(WAIT, http_task).await???;
    Ok(())
}

async fn assert_correlated_requests(
    client: &OndoDataClient,
    events: &mut mpsc::UnboundedReceiver<DataEvent>,
    id: InstrumentId,
    expected: &str,
) -> anyhow::Result<()> {
    let stamp = UnixNanos::default();
    let request_id = UUID4::new();
    client.request_instrument(RequestInstrument::new(
        id,
        None,
        None,
        Some(client.client_id()),
        request_id,
        stamp,
        None,
    ))?;
    let instrument = event(events, |event| {
        if let DataEvent::Response(DataResponse::Instrument(response)) = event {
            Some(response.clone())
        } else {
            None
        }
    })
    .await?;
    assert_eq!(instrument.correlation_id, request_id);
    assert_eq!(instrument.data.price_increment().to_string(), "0.02");
    let request_id = UUID4::new();
    let fill_time = Some("2026-11-23T13:06:45.773796862Z".parse()?);
    client.request_trades(RequestTrades::new(
        id,
        fill_time,
        fill_time,
        NonZeroUsize::new(2),
        Some(client.client_id()),
        request_id,
        stamp,
        None,
    ))?;
    let mut response = event(events, |event| match event {
        DataEvent::Response(response) => Some(response.clone()),
        _ => None,
    })
    .await?;
    response.trim_to_bounds();
    let DataResponse::Trades(trades) = response else {
        anyhow::bail!("expected trade history")
    };
    assert_eq!(trades.correlation_id, request_id);
    assert_eq!(trades.data.len(), 2);
    assert_eq!(
        trades
            .data
            .first()
            .context("first requested trade")?
            .trade_id
            .as_str(),
        expected
    );
    let invalid = UUID4::new();
    client.request_trades(RequestTrades::new(
        id,
        None,
        None,
        NonZeroUsize::new(17),
        Some(client.client_id()),
        invalid,
        stamp,
        None,
    ))?;
    let failed = event(events, |event| match event {
        DataEvent::RequestFailed(failed) => Some(anyhow::Ok(failed.clone())),
        DataEvent::Response(_) => Some(Err(anyhow::anyhow!("unexpected partial history"))),
        _ => None,
    })
    .await??;
    assert_eq!(failed.request_id, invalid);
    assert!(failed.response.is_none());
    Ok(())
}
